//go:build sqliteimport && !js && !wasm && !baremetal

package tileartifact

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
)

func TestMBTilesArtifactBatchConversions(t *testing.T) {
	sqlitetest.Require(t)
	for _, normalizedSource := range []bool{false, true} {
		for _, schema := range []MBTilesArtifactSchema{MBTilesSchemaFlat, MBTilesSchemaNormalized} {
			t.Run(fmt.Sprintf("normalized=%t/to=%s", normalizedSource, schema), func(t *testing.T) {
				sourcePath := filepath.Join(t.TempDir(), "source.mbtiles")
				source, err := sql.Open("sqlite", sourcePath)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = source.Close() })
				ddl := `CREATE TABLE metadata(name TEXT,value TEXT); INSERT INTO metadata VALUES('format','pbf');`
				if normalizedSource {
					ddl += `CREATE TABLE map(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_id TEXT); CREATE TABLE images(tile_id TEXT,tile_data BLOB);`
				} else {
					ddl += `CREATE TABLE tiles(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_data BLOB);`
				}
				if _, err := source.Exec(ddl); err != nil {
					t.Fatal(err)
				}
				payloads := make([][]byte, 7)
				for i := range payloads {
					id := i
					if normalizedSource {
						id /= 2
					}
					payloads[i] = bytes.Repeat([]byte{byte(id)}, 8193/(id+1))
					if normalizedSource {
						if _, err := source.Exec(`INSERT INTO map VALUES(4,0,?,?)`, i, fmt.Sprint(id)); err != nil {
							t.Fatal(err)
						}
						if i%2 == 0 {
							if _, err := source.Exec(`INSERT INTO images VALUES(?,?)`, fmt.Sprint(id), payloads[i]); err != nil {
								t.Fatal(err)
							}
						}
					} else if _, err := source.Exec(`INSERT INTO tiles VALUES(4,0,?,?)`, i, payloads[i]); err != nil {
						t.Fatal(err)
					}
				}
				if err := source.Close(); err != nil {
					t.Fatal(err)
				}
				target := filepath.Join(t.TempDir(), "dataset.tinysql")
				if _, err := ImportMBTilesArtifact(context.Background(), sourcePath, target, &MBTilesArtifactOptions{Schema: schema, BatchSize: 3, MaxMemoryBytes: 16 << 20}); err != nil {
					t.Fatal(err)
				}
				reader, err := OpenMBTilesReader(context.Background(), target, 4<<20)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = reader.Close() })
				for i, want := range payloads {
					got, found, err := reader.LookupTile(context.Background(), 4, 0, i)
					if err != nil || !found || !bytes.Equal(got, want) {
						t.Fatalf("tile %d: found=%v bytes=%d, want %d, err=%v", i, found, len(got), len(want), err)
					}
				}
			})
		}
	}
}

func TestQueryFlatArtifactTilesPreservesOrderAndPayload(t *testing.T) {
	sqlitetest.Require(t)
	const columns = "zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_data BLOB"
	for _, tt := range []struct {
		name string
		ddl  string
	}{
		{"unindexed", "CREATE TABLE tiles(" + columns + ")"},
		{"unrelated_index", "CREATE TABLE tiles(" + columns + "); CREATE INDEX tiles_xy ON tiles(tile_column,tile_row)"},
		{"indexed", "CREATE TABLE tiles(" + columns + "); CREATE UNIQUE INDEX tiles_zxy ON tiles(zoom_level,tile_column,tile_row)"},
		{"indexed_prefix", "CREATE TABLE tiles(" + columns + "); CREATE INDEX tiles_z ON tiles(zoom_level)"},
		{"partial_prefix", "CREATE TABLE tiles(" + columns + "); CREATE INDEX tiles_z ON tiles(zoom_level) WHERE zoom_level=2"},
		{"without_rowid", "CREATE TABLE tiles(" + columns + ",PRIMARY KEY(zoom_level,tile_column,tile_row)) WITHOUT ROWID"},
		{"shadowed_rowid", "CREATE TABLE tiles(" + columns + ",_rowid_ TEXT DEFAULT 'duplicate')"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db, err := sql.Open("sqlite", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			if _, err := db.Exec(tt.ddl); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`INSERT INTO tiles(zoom_level,tile_column,tile_row,tile_data) VALUES
				(2,2,1,X'02'),(2,0,2,X'00'),(2,1,1,X'01')`); err != nil {
				t.Fatal(err)
			}
			rows, err := queryFlatArtifactTiles(t.Context(), db)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			count := 0
			for rows.Next() {
				var z, x, y int
				var data []byte
				if err := rows.Scan(&z, &x, &y, &data); err != nil {
					t.Fatal(err)
				}
				if z != 2 || x != count || len(data) != 1 || data[0] != byte(x) {
					t.Fatalf("row %d: unexpected tile %d/%d/%d with data %v", count, z, x, y, data)
				}
				count++
			}
			if err := rows.Err(); err != nil || count != 3 {
				t.Fatalf("read %d tiles: %v", count, err)
			}
		})
	}
}

func TestQueryNormalizedArtifactTilesPreservesJoinMultiplicity(t *testing.T) {
	sqlitetest.Require(t)
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`
		CREATE TABLE map(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_id TEXT);
		CREATE TABLE images(tile_id TEXT COLLATE NOCASE,tile_data BLOB);
		CREATE INDEX images_id ON images(tile_id);
		INSERT INTO map VALUES (2,1,1,'missing'),(2,0,1,'shared');
		INSERT INTO images VALUES ('Shared',X'00'),('shared',X'01');
	`); err != nil {
		t.Fatal(err)
	}
	rows, err := queryNormalizedArtifactTiles(t.Context(), db, true)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var seen [2]bool
	for rows.Next() {
		var z, x, y int
		var id string
		var data []byte
		if err := rows.Scan(&z, &x, &y, &id, &data); err != nil {
			t.Fatal(err)
		}
		if z != 2 || x != 0 || y != 1 || id != "shared" || len(data) != 1 || data[0] > 1 || seen[data[0]] {
			t.Fatalf("unexpected join result %d/%d/%d tile_id %q: %x", z, x, y, id, data)
		}
		seen[data[0]] = true
	}
	if err := rows.Err(); err != nil || !seen[0] || !seen[1] {
		t.Fatalf("joined payloads seen = %v, error: %v", seen, err)
	}
}

func TestFlattenedMBTilesResourceEstimateCountsSharedPayloads(t *testing.T) {
	sqlitetest.Require(t)
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`
		CREATE TABLE images (tile_id TEXT PRIMARY KEY, tile_data BLOB);
		CREATE TABLE map (tile_id TEXT);
		INSERT INTO images VALUES ('shared', zeroblob(4096)), ('unused', zeroblob(8192));
		INSERT INTO map VALUES ('shared'), ('shared'), ('shared');
	`); err != nil {
		t.Fatal(err)
	}
	opts := &MBTilesArtifactOptions{Schema: MBTilesSchemaFlat, BatchSize: 1}
	dir := t.TempDir()
	plan, err := planMBTilesImport(t.Context(), db, artifactSourceNormalized, 0, dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(3*4096 + 3*320 + 8<<20); plan.estimate.EstimatedDisk != want {
		t.Fatalf("disk estimate = %d, want %d", plan.estimate.EstimatedDisk, want)
	}
	if _, err := db.Exec("INSERT INTO map VALUES ('missing')"); err != nil {
		t.Fatal(err)
	}
	if _, err := planMBTilesImport(t.Context(), db, artifactSourceNormalized, 0, dir, opts); err == nil {
		t.Fatal("resource preflight accepted a missing image reference")
	}
}
