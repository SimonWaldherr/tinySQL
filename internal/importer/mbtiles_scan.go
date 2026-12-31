//go:build !js && !wasm && !baremetal

package importer

import (
	"context"
	"fmt"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
)

// ScanMBTiles visits matching TMS rows in source order. The callback owns
// each payload and may stop the scan by returning an error.
func ScanMBTiles(ctx context.Context, path string, zooms []int, visit func(z, x, y int, data []byte) error) (err error) {
	src, err := openMBTilesInput(ctx, path)
	if err != nil {
		return fmt.Errorf("open mbtiles: %w", err)
	}
	defer errutil.Close(src, &err, "close MBTiles source")
	// Preserve OpenMBTiles validation even when the caller only wants tiles.
	if _, err := src.metadata(ctx); err != nil {
		return err
	}
	return src.scan(ctx, zooms, false, visit)
}
