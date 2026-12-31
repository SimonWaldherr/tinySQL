//go:build sqliteimport && !js && !wasm && !baremetal

package tiles_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/importer"
	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
	"github.com/SimonWaldherr/tinySQL/tiles"
)

// Optional real-file check. Compare both public readers against the original
// tiles view instead of treating one of the new paths as the reference.
func TestMBTilesArchiveParity(t *testing.T) {
	sqlitetest.Require(t)
	path := os.Getenv("TINYSQL_MBTILES_FIXTURE")
	if path == "" {
		t.Skip("set TINYSQL_MBTILES_FIXTURE to a finalized MBTiles archive")
	}
	ctx := t.Context()
	direct, err := tiles.OpenNativeMBTiles(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer direct.Close()
	target := filepath.Join(t.TempDir(), "test.ttiles")
	result, err := tiles.ImportMBTiles(ctx, path, target, &tiles.ImportOptions{BatchSize: 256, MaxMemoryBytes: 128 << 20})
	if err != nil {
		t.Fatal(err)
	}
	cached, err := tiles.OpenArtifact(ctx, target, tiles.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cached.Close()
	db, err := sql.Open("sqlite", "file:"+url.PathEscape(path)+"?mode=ro&immutable=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, "SELECT zoom_level,tile_column,tile_row,tile_data FROM tiles")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var count int64
	for rows.Next() {
		var k tiles.Key
		var want sql.RawBytes
		if err := rows.Scan(&k.Z, &k.X, &k.Y, &want); err != nil {
			t.Fatal(err)
		}
		got, ok, err := direct.LookupXYZ(ctx, k.Z, k.X, (1<<k.Z)-1-k.Y)
		if err != nil || !ok || !bytes.Equal(got, want) {
			t.Fatalf("direct %s: %v", k, err)
		}
		tile, ok, err := cached.Lookup(ctx, k)
		if err != nil || !ok || !bytes.Equal(tile.Data, want) {
			t.Fatalf("artifact %s: %v", k, err)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count == 0 || count != result.Info.Resources.TileCount {
		t.Fatalf("tiles %d vs %d", count, result.Info.Resources.TileCount)
	}
	t.Logf("%d tiles, %d images", count, result.Info.Resources.ImageRows)
}

func TestMBTilesSource(t *testing.T) {
	sqlitetest.Require(t)
	for _, kind := range []string{"INTEGER PRIMARY KEY", "TEXT UNIQUE"} {
		t.Run(kind, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "Küste #1.mbtiles")
			db, err := sql.Open("sqlite", p)
			if err != nil {
				t.Fatal(err)
			}
			_, err = db.Exec(`CREATE TABLE images(tile_data BLOB,tile_id ` + kind + `);
 CREATE TABLE map(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_id ` + strings.Fields(kind)[0] + `,PRIMARY KEY(zoom_level,tile_column,tile_row)) WITHOUT ROWID;
 CREATE VIEW tiles AS SELECT zoom_level,tile_column,tile_row,tile_data FROM map JOIN images USING(tile_id);
 CREATE TABLE metadata(name TEXT,value TEXT);
 INSERT INTO metadata VALUES('format','pbf');
 INSERT INTO images VALUES(X'00FF',1),(X'AA',2);
 INSERT INTO map VALUES(3,4,5,1),(3,4,6,1);`)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			r, err := tiles.OpenMBTiles(ctx, p)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			meta, ok, err := r.Metadata(ctx, "format")
			if !ok || err != nil || meta != "pbf" {
				t.Fatal(meta, ok, err)
			}
			a, ok, err := r.LookupXYZ(ctx, 3, 4, 2)
			if !ok || err != nil || !bytes.Equal(a, []byte{0, 255}) {
				t.Fatal(a, ok, err)
			}
			a[0] = 1
			b, ok, err := r.Lookup(ctx, tiles.Key{Z: 3, X: 4, Y: 5})
			if !ok || err != nil || !bytes.Equal(b.Data, []byte{0, 255}) {
				t.Fatal(b, ok, err)
			}
			if _, ok, err := r.LookupXYZ(ctx, 3, 4, 5); err != nil || ok {
				t.Fatal(ok, err)
			}
			if _, _, err := r.LookupXYZ(ctx, 31, 0, 0); err == nil {
				t.Fatal("invalid zoom")
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if _, _, err := r.LookupXYZ(cancelled, 3, 4, 2); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			result, err := tiles.ImportMBTiles(ctx, p, filepath.Join(t.TempDir(), "tiles"), nil)
			if err != nil {
				t.Fatal(err)
			}
			if result.Info.Resources.ImageRows != 1 || result.Info.Resources.TileCount != 2 {
				t.Fatal(result.Info.Resources)
			}
		})
	}
}

func TestMBTilesFlatAndWAL(t *testing.T) {
	sqlitetest.Require(t)
	path := filepath.Join(t.TempDir(), "flat.mbtiles")
	if err := createFixture(path); err != nil {
		t.Fatal(err)
	}
	r, err := tiles.OpenMBTiles(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := r.LookupXYZ(t.Context(), 2, 1, 3)
	if err != nil || !ok || !bytes.Equal(got, []byte{1, 1, 0}) {
		t.Fatal(got, ok, err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.LookupXYZ(t.Context(), 2, 1, 3); err == nil {
		t.Fatal("read after close")
	}
	if err := os.WriteFile(path+"-wal", []byte("pending"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := tiles.OpenMBTiles(t.Context(), path); err == nil {
		t.Fatal("ignored WAL")
	}
	if _, err := tiles.ImportMBTiles(t.Context(), path, filepath.Join(t.TempDir(), "test.ttiles"), nil); err == nil {
		t.Fatal("import ignored WAL")
	}
}

func TestMBTilesBrokenReference(t *testing.T) {
	sqlitetest.Require(t)
	for _, edit := range []string{"", "INSERT INTO images VALUES(1,X'FF'),(1,X'AA')"} {
		path := filepath.Join(t.TempDir(), "broken.mbtiles")
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec(`CREATE TABLE images(tile_id INTEGER,tile_data BLOB);
 CREATE TABLE map(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_id INTEGER);
 INSERT INTO map VALUES(2,1,0,1);` + edit)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		r, err := tiles.OpenMBTiles(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := r.LookupXYZ(t.Context(), 2, 1, 3); err == nil || ok {
			t.Fatal("broken reference returned as normal hit or miss")
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(t.TempDir(), "broken.ttiles")
		if _, err := tiles.ImportMBTiles(t.Context(), path, target, nil); err == nil {
			t.Fatal("invalid import accepted")
		}
		if _, err := os.Stat(target); !os.IsNotExist(err) {
			t.Fatal("invalid artifact published")
		}
	}
}

// All paths look up the same XYZ coordinate in an existing archive.
func BenchmarkMBTilesReuse(b *testing.B) {
	sqlitetest.Require(b)
	path := os.Getenv("TINYSQL_MBTILES_FIXTURE")
	if path == "" {
		b.Skip("set TINYSQL_MBTILES_FIXTURE")
	}
	ctx := b.Context()
	db, err := sql.Open("sqlite", "file:"+url.PathEscape(path)+"?mode=ro&immutable=1")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	var z, x, y int
	if err := db.QueryRow("SELECT zoom_level,tile_column,tile_row FROM tiles LIMIT 1").Scan(&z, &x, &y); err != nil {
		b.Fatal(err)
	}
	y = (1 << z) - 1 - y
	b.Run("one-off", func(b *testing.B) {
		for b.Loop() {
			if _, ok, err := importer.LookupMBTilesTile(ctx, path, z, x, y); err != nil || !ok {
				b.Fatal(err)
			}
		}
	})
	b.Run("reuse", func(b *testing.B) {
		r, err := tiles.OpenMBTiles(ctx, path)
		if err != nil {
			b.Fatal(err)
		}
		defer r.Close()
		for b.Loop() {
			if _, ok, err := r.LookupXYZ(ctx, z, x, y); err != nil || !ok {
				b.Fatal(err)
			}
		}
	})
	b.Run("native", func(b *testing.B) {
		r, err := tiles.OpenNativeMBTiles(ctx, path)
		if err != nil {
			b.Fatal(err)
		}
		defer r.Close()
		for b.Loop() {
			if _, ok, err := r.LookupXYZ(ctx, z, x, y); err != nil || !ok {
				b.Fatal(err)
			}
		}
	})
}

func TestNativeLayouts(t *testing.T) {
	sqlitetest.Require(t)
	for _, tc := range []struct{ name, ddl, insert string }{
		{"flat", "CREATE TABLE tiles(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_data BLOB);CREATE UNIQUE INDEX xyz ON tiles(zoom_level,tile_column,tile_row);", "INSERT INTO tiles VALUES(3,2,1,?)"},
		{"normalized", "CREATE TABLE map (\n zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_id TEXT); CREATE UNIQUE INDEX xyz ON map(zoom_level,tile_column,tile_row);CREATE TABLE images(tile_data BLOB,tile_id TEXT); CREATE UNIQUE INDEX ids ON images(tile_id);INSERT INTO map VALUES(3,2,1,'key');", "INSERT INTO images VALUES(?,'key')"},
		{"integer", "CREATE TABLE map(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_id INTEGER, PRIMARY KEY(zoom_level,tile_column,tile_row)) WITHOUT ROWID;CREATE TABLE images(tile_data BLOB,tile_id INTEGER PRIMARY KEY);INSERT INTO map VALUES(3,2,1,65536);", "INSERT INTO images VALUES(?,65536)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "test.mbtiles")
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err = db.Exec("PRAGMA page_size=512; CREATE TABLE metadata(name TEXT,value TEXT); INSERT INTO metadata VALUES('format','pbf');" + tc.ddl); err != nil {
				t.Fatal(err)
			}
			want := bytes.Repeat([]byte("payload"), 1200)
			if _, err = db.Exec(tc.insert, want); err != nil {
				t.Fatal(err)
			}
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
			r, err := tiles.OpenNativeMBTiles(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if v, ok, e := r.Metadata(ctx, "format"); e != nil || !ok || v != "pbf" {
				t.Fatal(v, ok, e)
			}
			data, ok, err := r.LookupXYZ(ctx, 3, 2, 6)
			if err != nil || !ok || !bytes.Equal(data, want) {
				t.Fatal(ok, err)
			}
			data[0]++
			tile, ok, err := r.Lookup(ctx, tiles.Key{Z: 3, X: 2, Y: 1})
			if err != nil || !ok || !bytes.Equal(tile.Data, want) {
				t.Fatal(ok, err)
			}
			if _, ok, e := r.LookupXYZ(ctx, 3, 2, 1); e != nil || ok {
				t.Fatal(ok, e)
			}
			if _, _, e := r.LookupXYZ(ctx, 3, 2, 8); e == nil {
				t.Fatal("invalid coordinate")
			}
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if _, _, e := r.LookupXYZ(canceled, 3, 2, 6); !errors.Is(e, context.Canceled) {
				t.Fatal(e)
			}
			if err = r.Close(); err != nil {
				t.Fatal(err)
			}
			if _, _, e := r.LookupXYZ(ctx, 3, 2, 6); !errors.Is(e, os.ErrClosed) {
				t.Fatal(e)
			}
		})
	}
}
