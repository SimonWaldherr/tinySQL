//go:build !js && !wasm && !baremetal

package tileartifact

import (
	"context"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
)

type tileSource interface {
	LookupTile(context.Context, int, int, int) ([]byte, bool, error)
	Close() error
}

// TileLookups keeps at most one immutable source open for one statement.
// A path expression can change on each row. Serialize replacement with
// lookup so nested evaluations cannot close a source still being read.
type TileLookups struct {
	mu     sync.Mutex
	path   string
	source tileSource
}

func (l *TileLookups) LookupXYZ(ctx context.Context, path string, z, x, y int) ([]byte, bool, error) {
	if err := validateTileCoordinate(z, x, y); err != nil {
		return nil, false, err
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.source == nil || l.path != path {
		if err := l.close(); err != nil {
			return nil, false, err
		}
		src, err := openTileSource(ctx, path)
		if err != nil {
			return nil, false, err
		}
		l.path, l.source = path, src
	}
	return l.source.LookupTile(ctx, z, x, (1<<z)-1-y)
}

func (l *TileLookups) close() error {
	if l.source == nil {
		return nil
	}
	err := l.source.Close()
	l.path, l.source = "", nil
	return err
}

// Close releases the last handle after all evaluations have completed.
func (l *TileLookups) Close() error { return l.close() }

// LookupMBTilesTile performs a one-off XYZ read.
func LookupMBTilesTile(ctx context.Context, path string, z, x, y int) (data []byte, found bool, err error) {
	var l TileLookups
	defer errutil.Close(&l, &err, "close MBTiles lookup")
	return l.LookupXYZ(ctx, path, z, x, y)
}
