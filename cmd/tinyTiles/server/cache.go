package server

import (
	"container/list"
	"context"
	"errors"
	"sync"

	"github.com/Karte-Bayern/tinyTiles/offline"
	tiles "github.com/SimonWaldherr/tinySQL/tiles"
)

// A Server owns one immutable artifact revision. XYZ and sync requests share
// the same TMS key space and immutable payloads; no cache survives replacement
// of that Server. The byte budget covers payloads/checksums, and the entry cap
// also bounds bookkeeping for tiny tiles.
const tileCacheMaxEntries = 4096

type tilePayload struct {
	data         []byte
	checksum     string
	missing      bool
	presenceOnly bool // known to exist, payload has not been loaded
}
type tileCacheEntry struct {
	key     tiles.Key
	payload tilePayload
}

type tileRead struct {
	done    chan struct{}
	payload tilePayload
	err     error
}

type tileCache struct {
	mu           sync.Mutex
	budget, used int64
	entries      map[tiles.Key]*list.Element
	reading      map[tiles.Key]*tileRead // nil means a read has no waiters yet
	order        list.List
}

var errTileReadAborted = errors.New("tile read stopped before completion")

func newTileCache(budget int64) *tileCache {
	if budget == 0 {
		return nil
	}
	return &tileCache{budget: budget, entries: make(map[tiles.Key]*list.Element), reading: make(map[tiles.Key]*tileRead)}
}
func (c *tileCache) get(key tiles.Key) (tilePayload, bool) {
	if c == nil {
		return tilePayload{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getLocked(key)
}

func (c *tileCache) getLocked(key tiles.Key) (tilePayload, bool) {
	if elem := c.entries[key]; elem != nil {
		c.order.MoveToFront(elem)
		return elem.Value.(*tileCacheEntry).payload, true
	}
	return tilePayload{}, false
}

func (c *tileCache) put(key tiles.Key, payload tilePayload) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putLocked(key, payload)
}

func (c *tileCache) putLocked(key tiles.Key, payload tilePayload) {
	size := int64(len(payload.data) + len(payload.checksum))
	if size > c.budget {
		return
	}
	elem := c.entries[key]
	if elem != nil {
		c.order.MoveToFront(elem)
		if !elem.Value.(*tileCacheEntry).payload.presenceOnly || payload.presenceOnly {
			return
		}
	}
	for c.used > c.budget-size || (elem == nil && len(c.entries) >= tileCacheMaxEntries) {
		victim := c.order.Back()
		entry := victim.Value.(*tileCacheEntry)
		c.used -= int64(len(entry.payload.data) + len(entry.payload.checksum))
		delete(c.entries, entry.key)
		if elem == nil {
			// Reuse the evicted element and keep it out of the remaining evictions.
			elem = victim
			c.order.MoveToFront(elem)
		} else {
			c.order.Remove(victim)
		}
	}
	if elem == nil {
		elem = c.order.PushFront(new(tileCacheEntry))
	}
	*elem.Value.(*tileCacheEntry) = tileCacheEntry{key: key, payload: payload}
	c.entries[key] = elem
	c.used += size
}

func (c *tileCache) lookup(ctx context.Context, key tiles.Key, read func(context.Context, tiles.Key) (tilePayload, error)) (tilePayload, error) {
	for {
		if err := ctx.Err(); err != nil {
			return tilePayload{}, err
		}
		if c == nil {
			return read(ctx, key)
		}
		c.mu.Lock()
		if payload, ok := c.getLocked(key); ok && !payload.presenceOnly {
			c.mu.Unlock()
			return payload, nil
		}
		pending, reading := c.reading[key]
		if !reading {
			if len(c.reading) >= tileCacheMaxEntries {
				c.mu.Unlock()
				payload, err := read(ctx, key)
				if err == nil {
					c.put(key, payload)
				}
				return payload, err
			}
			c.reading[key] = nil
			c.mu.Unlock()
			return c.readAndPublish(ctx, key, read)
		}
		if pending == nil {
			pending = &tileRead{done: make(chan struct{})}
			c.reading[key] = pending
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return tilePayload{}, ctx.Err()
		case <-pending.done:
			if err := ctx.Err(); err != nil {
				return tilePayload{}, err
			}
			// The reader used its own request context. A live waiter can
			// start a fresh read when that context ended before the lookup.
			if errors.Is(pending.err, context.Canceled) || errors.Is(pending.err, context.DeadlineExceeded) {
				continue
			}
			return pending.payload, pending.err
		}
	}
}

func (c *tileCache) readAndPublish(ctx context.Context, key tiles.Key, read func(context.Context, tiles.Key) (tilePayload, error)) (payload tilePayload, err error) {
	// Unblock other requests even if the read exits without returning.
	err = errTileReadAborted
	defer func() {
		c.mu.Lock()
		if err == nil {
			c.putLocked(key, payload)
		}
		pending := c.reading[key]
		delete(c.reading, key)
		c.mu.Unlock()
		if pending != nil {
			pending.payload, pending.err = payload, err
			close(pending.done)
		}
	}()
	return read(ctx, key)
}

func (s *Server) lookupTile(ctx context.Context, key tiles.Key) (tilePayload, bool, error) {
	payload, err := s.tileCache.lookup(ctx, key, s.readTile)
	return payload, err == nil && !payload.missing, err
}

func (s *Server) readTile(ctx context.Context, key tiles.Key) (tilePayload, error) {
	tile, found, err := s.dataset.LookupTMS(ctx, key)
	if err != nil {
		return tilePayload{}, err
	}
	if !found {
		// Absence is stable for the lifetime of this immutable revision.
		return tilePayload{missing: true}, nil
	}
	// Reader.Lookup transfers ownership of the payload. The HTTP path only
	// reads these bytes, including while another request evicts the entry.
	return tilePayload{data: tile.Data, checksum: offline.Checksum(tile.Data)}, nil
}

func (s *Server) hasTile(ctx context.Context, key tiles.Key) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if payload, ok := s.tileCache.get(key); ok {
		return !payload.missing, nil
	}
	found, err := s.dataset.HasTileTMS(ctx, key)
	if err == nil {
		s.tileCache.put(key, tilePayload{missing: !found, presenceOnly: found})
	}
	return found, err
}
