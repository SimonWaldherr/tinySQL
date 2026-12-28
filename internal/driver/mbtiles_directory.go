package driver

import (
	"context"
	"database/sql/driver"

	"github.com/SimonWaldherr/tinySQL/internal/tileindex"
)

// PrepareMBTiles optionally builds a projection of up to 1M coordinates.
// budget is an additional byte limit for span and key arrays, not a payload
// cache. Call once at startup via sql.Conn.Raw. No tiles are fetched here.
func (c *conn) PrepareMBTiles(ctx context.Context, budget int) error {
	if c.inTx || c.srv.embeddedDB || !c.srv.usesStorageBackend || !c.srv.db.IsReadOnly() {
		return driver.ErrSkip
	}
	c.srv.tileMu.Lock()
	defer c.srv.tileMu.Unlock()
	if err := c.srv.acquireReader(ctx); err != nil {
		return err
	}
	defer c.srv.releaseReader()
	c.srv.mu.RLock()
	defer c.srv.mu.RUnlock()
	if c.srv.db.IsRBACEnabled() {
		return driver.ErrSkip
	}
	if d := c.srv.tileDirectory.Load(); d != nil {
		return nil
	}
	plan, err := prepareMBTiles(c.srv.db, c.tenant)
	if err != nil {
		return err
	}
	defer plan.coords.Close()
	defer plan.images.Close()
	d, err := tileindex.Build(ctx, c.tenant, plan.mapIndex, &plan.images, budget)
	if err != nil {
		return err
	}
	c.srv.tileDirectory.Store(d)
	return nil
}
