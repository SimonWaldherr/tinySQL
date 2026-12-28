package driver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestMBTileLookup(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "projection")
	buildMBTilesLikeIndexArtifact(t, dir, 128, 10<<10, storage.ModePagedIndex)
	db, err := sql.Open("tinysql", "file:"+dir+"?mode=paged_index&read_only=1&max_memory_bytes=64KiB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	handle, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	err = handle.Raw(func(raw any) error {
		c := raw.(*conn)
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if err := c.PrepareMBTiles(cancelled, 1024); !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled prepare: %v", err)
		}
		if err := c.PrepareMBTiles(ctx, 1); err == nil {
			t.Error("accepted invalid budget")
		}
		check := func(x int) {
			t.Helper()
			payload, ok, err := c.LookupMBTile(ctx, 12, x, 0)
			if err != nil || !ok || len(payload) != 10<<10 || payload[0] != byte(x) {
				t.Errorf("x=%d found=%t size=%d err=%v", x, ok, len(payload), err)
				return
			}
			payload[0]++
		}
		check(0)
		if err := c.PrepareMBTiles(ctx, 1024); err != nil {
			return err
		}
		d := c.srv.tileDirectory.Load()
		if _, ok, covered := d.Find(c.tenant, 12, 0, 0); !ok || !covered {
			t.Error("missing directory hit")
		}
		if _, _, covered := d.Find("other", 12, 0, 0); covered {
			t.Error("cross-tenant directory hit")
		}
		if _, _, covered := d.Find(c.tenant, 12, 127, 0); covered {
			t.Error("directory exceeded its budget")
		}
		for _, x := range []int{0, 127, 1, 127, 0} {
			check(x)
		}
		if _, ok, err := c.LookupMBTile(ctx, 12, 0, 1); ok || err != nil {
			t.Errorf("gap: found=%v err=%v", ok, err)
		}
		if _, _, err := c.LookupMBTile(cancelled, 12, 0, 0); !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled read: %v", err)
		}
		skip := func() {
			t.Helper()
			if _, _, err := c.LookupMBTile(ctx, 12, 0, 0); !errors.Is(err, driver.ErrSkip) {
				t.Errorf("unavailable fast path: %v", err)
			}
			if err := c.PrepareMBTiles(ctx, 1024); !errors.Is(err, driver.ErrSkip) {
				t.Errorf("unavailable prepare: %v", err)
			}
		}
		c.inTx = true
		skip()
		c.inTx = false
		if err := c.srv.db.Catalog().CreateUser("fixture", "fixture", nil); err != nil {
			return err
		}
		skip()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
