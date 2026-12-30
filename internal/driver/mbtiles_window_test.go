package driver

import (
	"bytes"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Long image keys exhaust a 1 KiB builder after 13 rows without compaction.
// In coordinate order the final directory fits in just a few spans.
func windowFixture(tb testing.TB, size int) *sql.Conn {
	tb.Helper()
	dir := filepath.Join(tb.TempDir(), "projection")
	db, err := (storage.StorageConfig{Path: dir, Mode: storage.ModePagedIndex, CompactIntegerRows: true}).CreatePagedArtifact()
	if err != nil {
		tb.Fatal(err)
	}
	coords := storage.NewTable("map", []storage.Column{
		{Name: "zoom_level", Type: storage.IntType}, {Name: "tile_column", Type: storage.IntType},
		{Name: "tile_row", Type: storage.IntType}, {Name: "tile_id", Type: storage.TextType},
	}, false)
	images := storage.NewTable("images", []storage.Column{{Name: "tile_id", Type: storage.TextType}, {Name: "tile_data", Type: storage.BlobType}}, false)
	for y := 0; y < 256; y++ {
		if y == 201 {
			continue
		}
		n := y
		if y < 40 || y >= 240 {
			n = 0
		}
		id := fmt.Sprintf("%032d", n)
		coords.Rows = append(coords.Rows, []any{8, 0, y, id})
		if y == 0 || n != 0 {
			images.Rows = append(images.Rows, []any{id, bytes.Repeat([]byte{byte(n)}, size)})
		}
	}
	for table, cols := range map[*storage.Table][]string{coords: {"zoom_level", "tile_column", "tile_row"}, images: {"tile_id"}} {
		if err := table.CreateSecondaryIndex("idx_"+table.Name, cols, true); err != nil {
			tb.Fatal(err)
		}
		if err := db.Put("default", table); err != nil {
			tb.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		tb.Fatal(err)
	}
	pool, err := sql.Open("tinysql", "file:"+dir+"?mode=paged_index&read_only=1")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { pool.Close() })
	handle, err := pool.Conn(tb.Context())
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { handle.Close() })
	return handle
}

func TestMBTileWindows(t *testing.T) {
	for _, size := range []int{61, 1024, 1025} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			handle := windowFixture(t, size)
			err := handle.Raw(func(raw any) error {
				c := raw.(*conn)
				if err := c.PrepareMBTiles(t.Context(), 1024); err != nil {
					return err
				}
				d := c.srv.tileDirectory.Load()
				for round := 0; round < 2; round++ {
					for y := 0; y < 256; y++ {
						row, exists, covered := d.Find(c.tenant, 8, 0, y)
						if !covered || exists != (y != 201) {
							return fmt.Errorf("y=%d found=%t covered=%t", y, exists, covered)
						}
						data, found, err := c.LookupMBTile(t.Context(), 8, 0, y)
						if err != nil || found != exists {
							return fmt.Errorf("y=%d found=%t err=%v", y, found, err)
						}
						if !found {
							continue
						}
						want := byte(y)
						if y < 40 || y >= 240 {
							want = 0
						}
						if d.IsRepeated(row) != (want == 0) || !bytes.Equal(data, bytes.Repeat([]byte{want}, size)) {
							return fmt.Errorf("wrong image at y=%d row=%d", y, row)
						}
						data[0]++
					}
				}
				if (c.tiles.repeated != nil) != (size <= 1024) {
					return fmt.Errorf("retained %d bytes for size=%d", len(c.tiles.repeated), size)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func BenchmarkMBTileDirectoryWindow(b *testing.B) {
	for _, budget := range []int{0, 1024} {
		b.Run(fmt.Sprintf("budget=%d", budget), func(b *testing.B) {
			handle := windowFixture(b, 61)
			ctx := b.Context()
			err := handle.Raw(func(raw any) error {
				c := raw.(*conn)
				if budget != 0 {
					if err := c.PrepareMBTiles(ctx, budget); err != nil {
						return err
					}
				}
				y := 0
				for b.Loop() {
					y = (y + 77) & 255
					data, found, err := c.LookupMBTile(ctx, 8, 0, y)
					if err != nil || found != (y != 201) || (found && len(data) != 61) {
						return fmt.Errorf("y=%d found=%t err=%v", y, found, err)
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		})
	}
}
