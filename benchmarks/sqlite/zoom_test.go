package sqlite_test

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
)

// Build several zooms with deterministic TMS coordinates. Reversing the
// insertion order makes rowid order differ from coordinate index order.
func zoomArchive(t testing.TB, layout string, highest int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "levels.mbtiles")
	db, err := sql.Open("sqlite", path)
	check(t, err)
	defer db.Close()
	const schema = "CREATE TABLE tiles (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB,"
	keys := "PRIMARY KEY(zoom_level, tile_column, tile_row))"
	switch layout {
	case "primary":
		keys += " WITHOUT ROWID"
	case "descending":
		keys = "PRIMARY KEY(zoom_level DESC, tile_row, tile_column)) WITHOUT ROWID"
	case "secondary":
	case "secondary-desc":
		keys = "UNIQUE(zoom_level DESC, tile_column, tile_row))"
	case "unordered":
		keys = "PRIMARY KEY(tile_column, zoom_level, tile_row)) WITHOUT ROWID"
	default:
		t.Fatal(layout)
	}
	_, err = db.Exec(schema + keys)
	check(t, err)
	tx, err := db.Begin()
	check(t, err)
	defer tx.Rollback()
	for _, z := range []int{0, 4, 5, highest} {
		width := 1 << z
		_, err = tx.Exec(`WITH RECURSIVE n(i) AS (SELECT ?1 - 1 UNION ALL SELECT i-1 FROM n WHERE i>0)
			INSERT INTO tiles SELECT ?2, i / ?3, i % ?3, zeroblob(96) FROM n`, width*width, z, width)
		check(t, err)
	}
	check(t, tx.Commit())
	check(t, db.Close())
	return path
}

// BenchmarkMBTilesZoom reads 256 overview tiles from 1,049,857 records.
// Both readers return owned bytes. Database creation and open are untimed.
func BenchmarkMBTilesZoom(b *testing.B) {
	for _, layout := range []string{"primary", "secondary"} {
		b.Run(layout, func(b *testing.B) {
			path := zoomArchive(b, layout, 10)
			native, err := mbfile.OpenDatabase(b.Context(), path)
			check(b, err)
			defer native.Close()
			stmt, err := openSQLite(b, path).Prepare("SELECT zoom_level, tile_column, tile_row, tile_data FROM tiles WHERE zoom_level=?")
			check(b, err)
			defer stmt.Close()
			var count int
			accept := func(z, x, y int, data []byte) error {
				if z != 4 || x < 0 || x >= 16 || y < 0 || y >= 16 || len(data) != 96 {
					return fmt.Errorf("unexpected tile %d/%d/%d (%d bytes)", z, x, y, len(data))
				}
				count++
				return nil
			}
			b.Run("native", func(b *testing.B) {
				ctx := b.Context()
				for b.Loop() {
					count = 0
					if err := mbfile.ScanTiles(ctx, native, []int{4}, accept); err != nil || count != 256 {
						b.Fatalf("count=%d, err=%v", count, err)
					}
				}
			})
			b.Run("SQLite", func(b *testing.B) {
				ctx := b.Context()
				for b.Loop() {
					count = 0
					rows, err := stmt.QueryContext(ctx, 4)
					if err != nil {
						b.Fatal(err)
					}
					var z, x, y int
					var data []byte
					for rows.Next() {
						if err := rows.Scan(&z, &x, &y, &data); err != nil {
							b.Fatal(err)
						}
						if err := accept(z, x, y, data); err != nil {
							b.Fatal(err)
						}
					}
					if err := rows.Err(); err != nil || count != 256 {
						b.Fatalf("count=%d, err=%v", count, err)
					}
				}
			})
		})
	}
}

func TestZoomScanOrder(t *testing.T) {
	for layout, order := range map[string]string{
		"primary":        "zoom_level, tile_column, tile_row",
		"descending":     "zoom_level DESC, tile_row, tile_column",
		"secondary":      "rowid",
		"secondary-desc": "rowid",
		"unordered":      "tile_column, zoom_level, tile_row",
	} {
		t.Run(layout, func(t *testing.T) {
			ctx := t.Context()
			path := zoomArchive(t, layout, 8)
			db, err := mbfile.OpenDatabase(ctx, path)
			check(t, err)
			defer db.Close()
			ref := openSQLite(t, path)
			// Compare in physical order, including rows held in interior
			// index cells. Both paths must agree on the first N matches.
			rows, err := ref.Query("SELECT zoom_level, tile_column, tile_row FROM tiles ORDER BY " + order)
			check(t, err)
			defer rows.Close()
			var all []coordinate
			for rows.Next() {
				var k coordinate
				check(t, rows.Scan(&k.z, &k.x, &k.y))
				all = append(all, k)
			}
			check(t, rows.Err())
			for _, levels := range [][]int{{4}, {4, 0, 4}, {5, 4}, {5, 6, 0}, {8}, {3, 6, 7}, {-1, 9}, {8, 4, 0, 5}} {
				var want []coordinate
				for _, k := range all {
					if slices.Contains(levels, k.z) {
						want = append(want, k)
					}
				}
				original := slices.Clone(levels)
				var got []coordinate
				err = mbfile.ScanTilesBorrowed(ctx, db, levels, func(z, x, y int, data []byte) error {
					if len(data) != 96 {
						return fmt.Errorf("payload length %d", len(data))
					}
					got = append(got, coordinate{z, x, y})
					return nil
				})
				check(t, err)
				if !slices.Equal(levels, original) || !slices.Equal(got, want) {
					t.Fatalf("zooms %v changed to %v, got %d rows, want %d in storage order", original, levels, len(got), len(want))
				}
			}
			stop := errors.New("stop")
			seen := 0
			err = mbfile.ScanTiles(ctx, db, []int{4}, func(z, x, y int, data []byte) error {
				seen++
				return stop
			})
			if !errors.Is(err, stop) || seen != 1 {
				t.Fatalf("callback stopped after %d rows with %v", seen, err)
			}
		})
	}
}
