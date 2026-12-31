//go:build js || wasm || baremetal

package tileartifact

import (
	"context"
	"fmt"
)

// LookupMBTilesTile reports that MBTiles lookup is unavailable on this target.
func LookupMBTilesTile(ctx context.Context, filePath string, z, x, y int) ([]byte, bool, error) {
	return nil, false, fmt.Errorf("MBTiles/SQLite lookup is unavailable on this target")
}

type TileLookups struct{}

func (*TileLookups) LookupXYZ(ctx context.Context, path string, z, x, y int) ([]byte, bool, error) {
	return LookupMBTilesTile(ctx, path, z, x, y)
}
func (*TileLookups) Close() error { return nil }
