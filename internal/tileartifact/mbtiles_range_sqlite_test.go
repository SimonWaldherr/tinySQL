//go:build sqliteimport && !js && !wasm && !baremetal

package tileartifact

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
)

func TestSparseNormalizedTileRange(t *testing.T) {
	sqlitetest.Require(t)
	source := filepath.Join(t.TempDir(), "sparse.mbtiles")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		CREATE TABLE metadata(name TEXT, value TEXT);
		INSERT INTO metadata VALUES('name','sparse'),('format','png');
		CREATE TABLE map(zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_id TEXT);
		CREATE TABLE images(tile_id TEXT, tile_data BLOB);
		INSERT INTO images VALUES('shared',X'010203'), ('empty',X'');
		INSERT INTO map VALUES (30,0,5,'shared'),(30,0,6,'shared'),
			(30,536870912,4,'shared'),(30,536870912,5,'empty'),
			(30,1073741823,5,'shared');
	`)
	closeErr := db.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("create source: %v, close: %v", err, closeErr)
	}
	ctx := t.Context()
	artifact := filepath.Join(t.TempDir(), "sparse.ttiles")
	if _, err := ImportMBTilesArtifact(ctx, source, artifact, &MBTilesArtifactOptions{Schema: MBTilesSchemaNormalized, MaxMemoryBytes: 16 << 20}); err != nil {
		t.Fatal(err)
	}
	r, err := OpenMBTilesReader(ctx, artifact, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	for _, pos := range []struct {
		x, y  int
		found bool
	}{{0, 5, true}, {1 << 29, 5, true}, {0, 7, false}} {
		if found, err := r.HasTile(ctx, 30, pos.x, pos.y); err != nil || found != pos.found {
			t.Fatalf("HasTile(30, %d, %d) = %t, %v, want %t", pos.x, pos.y, found, err, pos.found)
		}
	}

	var xs []int
	var payloads [][]byte
	if err := r.ScanTileRange(ctx, 30, 0, 1<<30-1, 5, 5, func(z, x, y int, data []byte) bool {
		want := []byte{}
		if x == 0 || x == 1<<30-1 {
			want = []byte{1, 2, 3}
		}
		if z != 30 || y != 5 || !bytes.Equal(data, want) {
			t.Fatalf("unexpected tile %d/%d/%d with data %v", z, x, y, data)
		}
		xs = append(xs, x)
		payloads = append(payloads, data)
		return true
	}); err != nil || !slices.Equal(xs, []int{0, 1 << 29, 1<<30 - 1}) {
		t.Fatalf("range: x=%v, err=%v", xs, err)
	}
	payloads[0][0] = 99
	if !bytes.Equal(payloads[2], []byte{1, 2, 3}) {
		t.Fatal("tiles that reference the same image must have independent payloads")
	}
	if err := r.ScanTileRange(ctx, 30, 0, 1<<30-1, 7, 9, func(_, _, _ int, _ []byte) bool {
		t.Error("empty range returned a tile")
		return false
	}); err != nil {
		t.Fatal(err)
	}

	t.Run("small rectangle", func(t *testing.T) {
		var rows []int
		var tiles [][]byte
		err := r.ScanTileRange(ctx, 30, 0, 1, 5, 6, func(z, x, y int, data []byte) bool {
			if z != 30 || x != 0 {
				t.Fatalf("unexpected tile %d/%d/%d", z, x, y)
			}
			rows, tiles = append(rows, y), append(tiles, data)
			return true
		})
		if err != nil || !slices.Equal(rows, []int{5, 6}) {
			t.Fatalf("range: rows=%v, err=%v", rows, err)
		}
		if !bytes.Equal(tiles[0], []byte{1, 2, 3}) {
			t.Fatalf("first tile: got %v", tiles[0])
		}
		tiles[0][0] = 88
		if !bytes.Equal(tiles[1], []byte{1, 2, 3}) {
			t.Fatalf("shared image was mutated: %v", tiles[1])
		}
		calls := 0
		stopping, stop := context.WithCancel(ctx)
		defer stop()
		err = r.ScanTileRange(stopping, 30, 0, 1, 5, 6, func(_, _, _ int, _ []byte) bool {
			calls++
			stop()
			return false
		})
		if err != nil || calls != 1 {
			t.Fatalf("early stop: calls=%d, err=%v", calls, err)
		}
	})
}

func BenchmarkSparseTileRangeSQLite(b *testing.B) {
	sqlitetest.Require(b)
	payload := bytes.Repeat([]byte{123}, 900)
	fixture := sparseTileRangeBenchmarkFixture(payload)
	db, err := sql.Open("sqlite", filepath.Join(b.TempDir(), "sparse.mbtiles"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`
		CREATE TABLE metadata(name TEXT, value TEXT);
		INSERT INTO metadata VALUES('name','sparse'),('format','png');
		CREATE TABLE tiles(zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB,
			PRIMARY KEY(zoom_level, tile_column, tile_row)) WITHOUT ROWID;
	`); err != nil {
		b.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	for _, tile := range fixture {
		if _, err := tx.Exec("INSERT INTO tiles VALUES(?,?,?,?)", tile.Z, tile.X, tile.Y, tile.Data); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	stmt, err := db.Prepare(`
		SELECT tile_data FROM tiles WHERE zoom_level=? AND tile_column BETWEEN ? AND ?
		AND tile_row BETWEEN ? AND ? ORDER BY tile_column, tile_row
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	b.ReportAllocs()
	for b.Loop() {
		rows, err := stmt.QueryContext(b.Context(), 12, 0, 4095, 10, 11)
		if err != nil {
			b.Fatal(err)
		}
		count := 0
		for rows.Next() {
			var data []byte
			if err := rows.Scan(&data); err != nil || !bytes.Equal(data, payload) {
				_ = rows.Close()
				b.Fatalf("payload does not match (%d bytes), err=%v", len(data), err)
			}
			count++
		}
		if err := rows.Err(); err != nil || count != 64 {
			b.Fatalf("range: count=%d, err=%v", count, err)
		}
	}
}

const (
	normalizedBenchZoom    = 8
	normalizedBenchColumns = 64
	normalizedBenchRows    = 4096
	normalizedBenchImages  = 512
)

func normalizedTileBenchmarkFixture(b *testing.B) (string, [][]byte) {
	b.Helper()
	sqlitetest.Require(b)
	source := filepath.Join(b.TempDir(), "normalized.mbtiles")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`
		CREATE TABLE metadata(name TEXT, value TEXT);
		INSERT INTO metadata VALUES('name','normalized'),('format','png');
		CREATE TABLE map(zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_id TEXT,
			PRIMARY KEY(zoom_level, tile_column, tile_row)) WITHOUT ROWID;
		CREATE TABLE images(tile_id TEXT PRIMARY KEY, tile_data BLOB) WITHOUT ROWID;
	`); err != nil {
		b.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	ids, payloads := make([]string, normalizedBenchImages), make([][]byte, normalizedBenchImages)
	for i := range normalizedBenchImages {
		ids[i] = fmt.Sprintf("%032x", i)
		size := 900
		if i%8 == 0 {
			size = 9_000
		}
		payloads[i] = bytes.Repeat([]byte{byte(i), byte(i >> 8)}, size/2)
		if _, err := tx.Exec("INSERT INTO images VALUES (?,?)", ids[i], payloads[i]); err != nil {
			b.Fatal(err)
		}
	}
	for i := range normalizedBenchRows {
		if _, err := tx.Exec("INSERT INTO map VALUES (?,?,?,?)", normalizedBenchZoom, i/normalizedBenchColumns, i%normalizedBenchColumns, ids[i%normalizedBenchImages]); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	return source, payloads
}

func BenchmarkNormalizedTilePoint(b *testing.B) {
	source, payloads := normalizedTileBenchmarkFixture(b)
	ctx := b.Context()
	b.Run("tinySQL", func(b *testing.B) {
		artifact := filepath.Join(b.TempDir(), "normalized.ttiles")
		if _, err := ImportMBTilesArtifact(ctx, source, artifact, &MBTilesArtifactOptions{Schema: MBTilesSchemaNormalized}); err != nil {
			b.Fatal(err)
		}
		reader, err := OpenMBTilesReader(ctx, artifact, 4<<20)
		if err != nil {
			b.Fatal(err)
		}
		defer reader.Close()
		b.ReportAllocs()
		for i := 0; b.Loop(); i = (i + 73) % normalizedBenchRows {
			data, found, err := reader.LookupTile(ctx, normalizedBenchZoom, i/normalizedBenchColumns, i%normalizedBenchColumns)
			if err != nil || !found || !bytes.Equal(data, payloads[i%normalizedBenchImages]) {
				b.Fatalf("tile %d: found=%v, error=%v", i, found, err)
			}
		}
	})
	b.Run("SQLite", func(b *testing.B) {
		db, err := sql.Open("sqlite", "file:"+source+"?mode=ro&immutable=1")
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		stmt, err := db.Prepare(`SELECT tile_data FROM map JOIN images USING(tile_id)
			WHERE zoom_level=? AND tile_column=? AND tile_row=?`)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Close()
		b.ReportAllocs()
		for i := 0; b.Loop(); i = (i + 73) % normalizedBenchRows {
			var data []byte
			err := stmt.QueryRowContext(ctx, normalizedBenchZoom, i/normalizedBenchColumns, i%normalizedBenchColumns).Scan(&data)
			if err != nil || !bytes.Equal(data, payloads[i%normalizedBenchImages]) {
				b.Fatalf("tile %d: error=%v", i, err)
			}
		}
	})
}

func BenchmarkNormalizedTileRange(b *testing.B) {
	const zoom, width = normalizedBenchZoom, normalizedBenchColumns
	source, payloads := normalizedTileBenchmarkFixture(b)
	ctx := b.Context()
	for _, tt := range []struct {
		name string
		yMin int
	}{{"inline", 10}, {"mixed", 7}} {
		b.Run(tt.name, func(b *testing.B) {
			check := func(b *testing.B, n, x, y int, data []byte) {
				if x != n/2 || y != tt.yMin+n%2 || !bytes.Equal(data, payloads[(x*width+y)%normalizedBenchImages]) {
					b.Fatalf("tile %d has position %d/%d or mismatched payload", n, x, y)
				}
			}
			b.Run("tinySQL", func(b *testing.B) {
				target := filepath.Join(b.TempDir(), "normalized.ttiles")
				if _, err := ImportMBTilesArtifact(ctx, source, target, nil); err != nil {
					b.Fatal(err)
				}
				reader, err := OpenMBTilesReader(ctx, target, 4<<20)
				if err != nil {
					b.Fatal(err)
				}
				defer reader.Close()
				b.ReportAllocs()
				for b.Loop() {
					count := 0
					err := reader.ScanTileRange(ctx, zoom, 0, width-1, tt.yMin, tt.yMin+1, func(_, x, y int, data []byte) bool {
						check(b, count, x, y, data)
						count++
						return true
					})
					if err != nil || count != width*2 {
						b.Fatalf("range: count=%d, error=%v", count, err)
					}
				}
			})
			b.Run("SQLite", func(b *testing.B) {
				db, err := sql.Open("sqlite", "file:"+source+"?mode=ro&immutable=1")
				if err != nil {
					b.Fatal(err)
				}
				defer db.Close()
				stmt, err := db.Prepare(`SELECT tile_column, tile_row, tile_data FROM map JOIN images USING(tile_id)
					WHERE zoom_level=? AND tile_column BETWEEN ? AND ? AND tile_row BETWEEN ? AND ?
					ORDER BY tile_column, tile_row`)
				if err != nil {
					b.Fatal(err)
				}
				defer stmt.Close()
				b.ReportAllocs()
				for b.Loop() {
					rows, err := stmt.QueryContext(ctx, zoom, 0, width-1, tt.yMin, tt.yMin+1)
					if err != nil {
						b.Fatal(err)
					}
					count := 0
					for rows.Next() {
						var x, y int
						var data []byte
						if err := rows.Scan(&x, &y, &data); err != nil {
							_ = rows.Close()
							b.Fatal(err)
						}
						check(b, count, x, y, data)
						count++
					}
					if err := rows.Err(); err != nil || count != width*2 {
						b.Fatalf("range: count=%d, error=%v", count, err)
					}
				}
			})
		})
	}
}

func BenchmarkSmallNormalizedTileRange(b *testing.B) {
	source, payloads := normalizedTileBenchmarkFixture(b)
	target := filepath.Join(b.TempDir(), "normalized.ttiles")
	if _, err := ImportMBTilesArtifact(b.Context(), source, target, nil); err != nil {
		b.Fatal(err)
	}
	reader, err := OpenMBTilesReader(b.Context(), target, 4<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer reader.Close()
	for _, window := range []struct {
		name        string
		xMin, width int
		height      int
		count       int
	}{
		{"1x1", 4, 1, 1, 1},
		{"2x1", 4, 2, 1, 2},
		{"1x2", 4, 1, 2, 2},
		{"2x2", 4, 2, 2, 4},
		{"4x4", 4, 4, 4, 16},
		{"8x8", 4, 8, 8, 64},
		{"edge8x8", normalizedBenchColumns - 2, 8, 8, 16},
		{"empty8x8", normalizedBenchColumns, 8, 8, 0},
	} {
		b.Run(window.name, func(b *testing.B) {
			const yMin = 7
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				count := 0
				err := reader.ScanTileRange(ctx, normalizedBenchZoom, window.xMin, window.xMin+window.width-1, yMin, yMin+window.height-1, func(_, x, y int, data []byte) bool {
					expected := payloads[(x*normalizedBenchColumns+y)%normalizedBenchImages]
					if x != window.xMin+count/window.height || y != yMin+count%window.height || !bytes.Equal(data, expected) {
						b.Fatalf("tile %d has position %d/%d or mismatched payload", count, x, y)
					}
					count++
					return true
				})
				if err != nil || count != window.count {
					b.Fatalf("range: count=%d, err=%v", count, err)
				}
			}
		})
	}
}

func BenchmarkFirstNormalizedTileRead(b *testing.B) {
	const zoom, x, y = normalizedBenchZoom, 5, 8
	source, payloads := normalizedTileBenchmarkFixture(b)
	want := payloads[(x*normalizedBenchColumns+y)%normalizedBenchImages]
	ctx := b.Context()
	target := filepath.Join(b.TempDir(), "normalized.ttiles")
	if _, err := ImportMBTilesArtifact(ctx, source, target, nil); err != nil {
		b.Fatal(err)
	}
	for _, tt := range []struct {
		name        string
		forgetAudit bool
	}{{"tinySQL/uncached-audit", true}, {"tinySQL/cached-audit", false}} {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if tt.forgetAudit {
					b.StopTimer()
					artifactValidationCache.Lock()
					delete(artifactValidationCache.entries, target)
					artifactValidationCache.Unlock()
					b.StartTimer()
				}
				reader, err := OpenMBTilesReader(ctx, target, 4<<20)
				if err != nil {
					b.Fatal(err)
				}
				got, found, lookupErr := reader.LookupTile(ctx, zoom, x, y)
				if closeErr := reader.Close(); lookupErr != nil || closeErr != nil || !found || !bytes.Equal(got, want) {
					b.Fatalf("first tile: found=%v, lookup=%v, close=%v", found, lookupErr, closeErr)
				}
			}
		})
	}
	b.Run("SQLite/immutable", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			db, err := sql.Open("sqlite", "file:"+source+"?mode=ro&immutable=1")
			if err != nil {
				b.Fatal(err)
			}
			var got []byte
			lookupErr := db.QueryRowContext(ctx, `SELECT tile_data FROM map JOIN images USING(tile_id)
				WHERE zoom_level=? AND tile_column=? AND tile_row=?`, zoom, x, y).Scan(&got)
			if closeErr := db.Close(); lookupErr != nil || closeErr != nil || !bytes.Equal(got, want) {
				b.Fatalf("first SQLite tile: lookup=%v, close=%v", lookupErr, closeErr)
			}
		}
	})
}
