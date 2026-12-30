package driver

import (
	"bytes"
	"context"
	"database/sql/driver"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
	"github.com/SimonWaldherr/tinySQL/internal/tileindex"
)

// mbtilesPlan is connection-local. database/sql serializes Raw calls on a
// physical connection. The roots are stable only on an immutable backend.
type mbtilesPlan struct {
	mapIndex       *storage.PagedIndexLocator
	coords, images storage.SequentialIndexBytesLookup
	repeated       []byte
}

// LookupMBTile is the optional sql.Conn.Raw fast path for a normalized,
// immutable MBTiles projection. Coordinates are TMS. The result belongs to
// the caller. ErrSkip requests a fallback to ordinary SQL, never a cache miss.
func (c *conn) LookupMBTile(ctx context.Context, z, x, y int) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if c.inTx || c.srv.embeddedDB || !c.srv.usesStorageBackend || !c.srv.db.IsReadOnly() {
		return nil, false, driver.ErrSkip
	}
	if z < 0 || z > 30 || x < 0 || y < 0 || x >= 1<<z || y >= 1<<z {
		return nil, false, driver.ErrSkip
	}
	if err := c.srv.acquireReader(ctx); err != nil {
		return nil, false, err
	}
	defer c.srv.releaseReader()
	c.srv.mu.RLock()
	defer c.srv.mu.RUnlock()
	if c.srv.db.IsRBACEnabled() {
		return nil, false, driver.ErrSkip
	}
	if c.tiles == nil {
		plan, err := prepareMBTiles(c.srv.db, c.tenant)
		if err != nil {
			return nil, false, err
		}
		c.tiles = plan
	}
	var payload []byte
	receive := func(b []byte) error { payload = b; return nil }
	var found bool
	var err error
	directory := c.srv.tileDirectory.Load()
	if row, exists, covered := directory.Find(c.tenant, z, x, y); covered {
		if !exists {
			return nil, false, nil
		}
		// One tiny image (often open water) can cover most of a map.
		// The shared directory and its chosen row are immutable. Never
		// expose the cached slice or retain a whole overflow buffer.
		repeated := directory.IsRepeated(row)
		if repeated && c.tiles.repeated != nil {
			payload, found = bytes.Clone(c.tiles.repeated), true
		} else {
			found, err = c.tiles.images.LookupRowID(row, receive)
			if repeated && found && err == nil && len(payload) <= 1024 {
				c.tiles.repeated = bytes.Clone(payload)
			}
		}
	} else {
		var coord [64]byte
		key := tileindex.AppendKey(coord[:0], z, x, y)
		var text [128]byte
		id := text[:0]
		found, err = c.tiles.coords.VisitText(key, func(v []byte) { id = storage.AppendCanonicalIndexText(id, v) })
		if err != nil || !found {
			return nil, false, err
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		found, err = c.tiles.images.Lookup(id, receive)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return nil, false, err
	}
	return payload, found, nil
}

func prepareMBTiles(db *storage.DB, tenant string) (*mbtilesPlan, error) {
	coords, err := tileIndex(db, tenant, "map", []string{"zoom_level", "tile_column", "tile_row", "tile_id"}, []storage.ColType{storage.IntType, storage.IntType, storage.IntType, storage.TextType})
	if err != nil {
		return nil, err
	}
	images, err := tileIndex(db, tenant, "images", []string{"tile_id", "tile_data"}, []storage.ColType{storage.TextType, storage.BlobType})
	if err != nil {
		return nil, err
	}
	return &mbtilesPlan{mapIndex: coords, coords: coords.NewSequentialBytesLookup(3, false), images: images.NewSequentialBytesLookup(1, false)}, nil
}

// The physical decoder uses column offsets. Reject schemas and index orders
// that do not exactly match, even if an index has a familiar name.
func tileIndex(db *storage.DB, tenant, table string, names []string, kinds []storage.ColType) (*storage.PagedIndexLocator, error) {
	t, ok, err := db.PagedIndexMetadata(tenant, table)
	if err != nil {
		return nil, err
	}
	if !ok || len(t.Cols) != len(names) {
		return nil, driver.ErrSkip
	}
	for i, col := range t.Cols {
		if !strings.EqualFold(col.Name, names[i]) || col.Type != kinds[i] {
			return nil, driver.ErrSkip
		}
	}
	for name, index := range t.Indexes {
		if !index.Unique || !slices.EqualFunc(index.Columns, names[:len(names)-1], strings.EqualFold) {
			continue
		}
		locator, found, err := db.LocatePagedIndex(tenant, table, name)
		if err != nil {
			return nil, err
		}
		if found {
			return locator, nil
		}
	}
	return nil, driver.ErrSkip
}
