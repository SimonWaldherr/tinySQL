//go:build sqliteimport && !js && !wasm && !baremetal

package tileartifact

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/sqliteconn"
)

// LookupMBTilesTile performs a one-off XYZ read. Reuse an open SQLiteSource
// for repeated requests. A coordinate outside the archive returns found=false.
func LookupMBTilesTile(ctx context.Context, filePath string, z, x, y int) (data []byte, found bool, err error) {
	if err := validateTileCoordinate(z, x, y); err != nil {
		return nil, false, err
	}
	if !sqliteconn.Available() {
		return lookupNativeTile(ctx, filePath, z, x, y)
	}
	src, err := OpenSQLiteSource(ctx, filePath)
	if err != nil {
		return nil, false, err
	}
	defer errutil.Close(src, &err, "close MBTiles lookup database")
	return src.LookupXYZ(ctx, z, x, y)
}
