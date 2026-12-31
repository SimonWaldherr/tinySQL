//go:build !js && !wasm && !baremetal

package tiles

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
)

type nativeMBTiles struct{ *mbfile.Reader }

// OpenNativeMBTiles reads supported immutable MBTiles layouts without SQL.
// Share one handle across goroutines. Close waits for in-flight lookups.
func OpenNativeMBTiles(ctx context.Context, path string) (MBTiles, error) {
	r, err := mbfile.Open(ctx, path)
	if err != nil {
		return nil, err
	}
	return &nativeMBTiles{r}, nil
}

func (r *nativeMBTiles) Lookup(ctx context.Context, k Key) (Tile, bool, error) {
	if err := k.Validate(); err != nil {
		return Tile{}, false, err
	}
	data, ok, err := r.LookupTile(ctx, k.Z, k.X, k.Y)
	if !ok {
		return Tile{}, false, err
	}
	return Tile{Key: k, Data: data}, true, nil
}

func (r *nativeMBTiles) LookupXYZ(ctx context.Context, z, x, y int) ([]byte, bool, error) {
	if err := (Key{Z: z, X: x, Y: y}).Validate(); err != nil {
		return nil, false, err
	}
	return r.LookupTile(ctx, z, x, (1<<z)-1-y)
}
