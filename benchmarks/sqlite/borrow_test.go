package sqlite_test

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
)

func TestMBTilesNestedOverflow(t *testing.T) {
	// The map key must remain intact while the image B-tree is searched.
	// Both rows span overflow pages, and the map key and the start of the
	// payload would overlap in a single shared record buffer.
	path := filepath.Join(t.TempDir(), "overflow.mbtiles")
	writer, err := sql.Open("sqlite", path)
	check(t, err)
	defer writer.Close()
	_, err = writer.Exec(`PRAGMA page_size=512;
		CREATE TABLE map (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_id TEXT, padding BLOB);
		CREATE TABLE images (tile_data BLOB, tile_id TEXT PRIMARY KEY);
		INSERT INTO map VALUES (1,0,0,'a',zeroblob(1600)),(1,1,0,'b',zeroblob(1600));
		INSERT INTO images VALUES (zeroblob(1024),'a'),(zeroblob(900),'b')`)
	check(t, err)
	check(t, writer.Close())

	ctx := t.Context()
	db, err := mbfile.OpenDatabase(ctx, path)
	check(t, err)
	defer db.Close()
	var owned [][]byte
	check(t, mbfile.ScanTiles(ctx, db, nil, func(_, _, _ int, data []byte) error {
		owned = append(owned, data)
		return nil
	}))
	if len(owned) != 2 || len(owned[0]) != 1024 || len(owned[1]) != 900 {
		t.Fatal("unexpected tile counts or lengths")
	}
	owned[0][0]++
	if owned[1][0] != 0 {
		t.Fatal("owned tiles share mutable bytes")
	}
	count := 0
	check(t, mbfile.ScanTilesBorrowed(ctx, db, nil, func(z, x, y int, data []byte) error {
		if z != 1 || x != count || y != 0 || count >= len(owned) || !bytes.Equal(data, make([]byte, len(owned[x]))) {
			t.Fatalf("borrowed tile %d/%d/%d", z, x, y)
		}
		count++
		return nil
	}))
	if count != 2 || owned[0][0] != 1 {
		t.Fatal("borrowed scan missed a tile or changed an owned tile")
	}
}

// Hash identical payloads as an index-only consumer would.
func BenchmarkMBTilesHashScan(b *testing.B) {
	for _, layout := range []string{"flat", "normalized"} {
		b.Run(layout, func(b *testing.B) {
			ctx := b.Context()
			path, keys := archive(b, layout, 4096)
			db, err := mbfile.OpenDatabase(ctx, path)
			check(b, err)
			defer db.Close()
			for _, borrowed := range []bool{false, true} {
				scan, name := mbfile.ScanTiles, "owned"
				if borrowed {
					scan, name = mbfile.ScanTilesBorrowed, "borrowed"
				}
				b.Run(name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						count := 0
						err := scan(ctx, db, nil, func(_, _, _ int, data []byte) error {
							_ = sha256.Sum256(data)
							count++
							return nil
						})
						if err != nil || count != len(keys) {
							b.Fatalf("scanned %d tiles: %v", count, err)
						}
					}
				})
			}
		})
	}
}
