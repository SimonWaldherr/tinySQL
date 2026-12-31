package sqlite_test

import (
	"bytes"
	"database/sql"
	"fmt"
	"image"
	"image/png"
	"math/rand/v2"
	"net/url"
	"path/filepath"
	"testing"

	_ "github.com/SimonWaldherr/tinySQL/extensions/sqlite"
	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
)

type coordinate struct{ z, x, y int }

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Use real 256 px PNGs. Some contain enough detail to span overflow pages.
func tilePNG(t testing.TB, id int) []byte {
	img := image.NewGray(image.Rect(0, 0, 256, 256))
	for i := range img.Pix {
		img.Pix[i] = byte(id)
	}
	if id%32 == 0 {
		rng := rand.New(rand.NewPCG(uint64(id), 11))
		for i := range 8192 {
			img.Pix[i] = byte(rng.Uint32())
		}
	}
	var buf bytes.Buffer
	check(t, png.Encode(&buf, img))
	return buf.Bytes()
}

// All layouts expose the same tiles relation at two TMS zoom levels. The
// normalized archive shares identical images across multiple coordinates.
func archive(t testing.TB, layout string, count int) (string, []coordinate) {
	path := filepath.Join(t.TempDir(), "sample.mbtiles")
	db, err := sql.Open("sqlite", path)
	check(t, err)
	defer db.Close()
	tx, err := db.Begin()
	check(t, err)
	defer tx.Rollback()
	_, err = tx.Exec(`CREATE TABLE metadata (name TEXT PRIMARY KEY, value TEXT);
		INSERT INTO metadata VALUES ('name','sample'), ('format','png')`)
	check(t, err)
	ddl := `CREATE TABLE tiles (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB);
		CREATE UNIQUE INDEX tile_index ON tiles (zoom_level, tile_column, tile_row)`
	insert := "INSERT INTO tiles VALUES (?,?,?,?)"
	if layout == "hashed" {
		ddl = `CREATE TABLE tiles_with_hash (tile_row INTEGER, tile_data BLOB, tile_hash TEXT,
				tile_column INTEGER, zoom_level INTEGER, UNIQUE(tile_row,zoom_level,tile_column));
			CREATE VIEW tiles AS SELECT zoom_level, tile_column, tile_row, tile_data FROM tiles_with_hash`
		insert = "INSERT INTO tiles_with_hash(zoom_level,tile_column,tile_row,tile_data) VALUES (?,?,?,?)"
	}
	if layout == "normalized" {
		ddl = `CREATE TABLE map (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_id TEXT,
				PRIMARY KEY (zoom_level, tile_column, tile_row)) WITHOUT ROWID;
			CREATE TABLE images (tile_id TEXT PRIMARY KEY, tile_data BLOB) WITHOUT ROWID;
			CREATE VIEW tiles AS SELECT zoom_level, tile_column, tile_row, tile_data
				FROM map JOIN images USING (tile_id)`
		insert = "INSERT INTO map VALUES (?,?,?,?)"
	}
	_, err = tx.Exec(ddl)
	check(t, err)
	var payload [256]any
	for i := range payload {
		data := tilePNG(t, i)
		if layout == "normalized" {
			id := fmt.Sprintf("image-%03d", i)
			_, err := tx.Exec("INSERT INTO images VALUES (?,?)", id, data)
			check(t, err)
			payload[i] = id
		} else {
			payload[i] = data
		}
	}
	stmt, err := tx.Prepare(insert)
	check(t, err)
	keys := make([]coordinate, count)
	for i := range keys {
		k := coordinate{8 + i%2, i / 2 % 128, i / 256}
		keys[i] = k
		_, err := stmt.Exec(k.z, k.x, k.y, payload[(i*37+i/256)%len(payload)])
		check(t, err)
	}
	check(t, stmt.Close())
	check(t, tx.Commit())
	check(t, db.Close())
	return path, keys
}

func openSQLite(t testing.TB, path string) *sql.DB {
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "mode=ro&immutable=1"}
	db, err := sql.Open("sqlite", u.String())
	check(t, err)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { check(t, db.Close()) })
	return db
}

const pointSQL = `SELECT tile_data FROM tiles WHERE zoom_level=? AND tile_column=? AND tile_row=?`

// Verify the exact request sequence and warm both readers before measuring.
func points(t testing.TB, db *sql.DB, path string, keys []coordinate) (*mbfile.Reader, *sql.Stmt) {
	ctx := t.Context()
	reader, err := mbfile.Open(ctx, path)
	check(t, err)
	t.Cleanup(func() { check(t, reader.Close()) })
	stmt, err := db.PrepareContext(ctx, pointSQL)
	check(t, err)
	t.Cleanup(func() { check(t, stmt.Close()) })
	for _, k := range keys {
		var want []byte
		check(t, stmt.QueryRowContext(ctx, k.z, k.x, k.y).Scan(&want))
		got, ok, err := reader.LookupTile(ctx, k.z, k.x, k.y)
		check(t, err)
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("tile mismatch at %v", k)
		}
	}
	return reader, stmt
}

func TestMBTilesParity(t *testing.T) {
	for _, layout := range []string{"flat", "hashed", "normalized"} {
		t.Run(layout, func(t *testing.T) {
			path, keys := archive(t, layout, 2048)
			db := openSQLite(t, path)
			reader, stmt := points(t, db, path, keys)
			ctx := t.Context()
			for _, k := range []coordinate{{8, 0, 10}, {9, 500, 7}, {10, 5, 1}} {
				var data []byte
				err := stmt.QueryRowContext(ctx, k.z, k.x, k.y).Scan(&data)
				_, found, nativeErr := reader.LookupTile(ctx, k.z, k.x, k.y)
				if err != sql.ErrNoRows || found || nativeErr != nil {
					t.Fatalf("miss at %v: sqlite=%v native=(%v, %v)", k, err, found, nativeErr)
				}
			}

			native, err := mbfile.OpenDatabase(ctx, path)
			check(t, err)
			defer native.Close()
			for _, zooms := range [][]int{nil, {9}, {10}} {
				query := "SELECT zoom_level, tile_column, tile_row, tile_data FROM tiles"
				var args []any
				if len(zooms) == 1 {
					query += " WHERE zoom_level=?"
					args = append(args, zooms[0])
				}
				rows, err := db.QueryContext(ctx, query, args...)
				check(t, err)
				want := make(map[coordinate][]byte)
				for rows.Next() {
					var k coordinate
					var data []byte
					check(t, rows.Scan(&k.z, &k.x, &k.y, &data))
					want[k] = data
				}
				check(t, rows.Err())
				check(t, rows.Close())
				err = mbfile.ScanTiles(ctx, native, zooms, func(z, x, y int, data []byte) error {
					k := coordinate{z, x, y}
					if expected, ok := want[k]; !ok || !bytes.Equal(data, expected) {
						return fmt.Errorf("unexpected or different tile at %v for zooms %v", k, zooms)
					}
					delete(want, k)
					return nil
				})
				check(t, err)
				if len(want) != 0 {
					t.Fatalf("missing %d tiles for zooms %v", len(want), zooms)
				}
			}
		})
	}
}

// Each iteration returns one owned BLOB from the same immutable file. Opening
// the archive, preparing SQL, checking results and shuffling keys are untimed.
func BenchmarkMBTilesLookup(b *testing.B) {
	for _, layout := range []string{"flat", "normalized"} {
		b.Run(layout, func(b *testing.B) {
			path, keys := archive(b, layout, 16_384)
			rng := rand.New(rand.NewPCG(1234, 5678))
			rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
			reader, stmt := points(b, openSQLite(b, path), path, keys)
			b.Run("tinySQL", func(b *testing.B) {
				ctx := b.Context()
				b.ReportAllocs()
				for i := 0; b.Loop(); i++ {
					k := keys[i%len(keys)]
					data, ok, err := reader.LookupTile(ctx, k.z, k.x, k.y)
					if err != nil || !ok || len(data) == 0 {
						b.Fatalf("lookup %v: %v", k, err)
					}
				}
			})
			b.Run("SQLite", func(b *testing.B) {
				ctx := b.Context()
				b.ReportAllocs()
				for i := 0; b.Loop(); i++ {
					k := keys[i%len(keys)]
					var data []byte
					err := stmt.QueryRowContext(ctx, k.z, k.x, k.y).Scan(&data)
					if err != nil || len(data) == 0 {
						b.Fatalf("lookup %v: %v", k, err)
					}
				}
			})
		})
	}
}
