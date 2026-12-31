//go:build !js && !wasm && !baremetal

package tileartifact

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
)

func lookupNativeTile(ctx context.Context, path string, z, x, y int) (data []byte, found bool, err error) {
	src, err := mbfile.Open(ctx, path)
	if err != nil {
		return nil, false, err
	}
	defer errutil.Close(src, &err, "close MBTiles lookup")
	return src.LookupTile(ctx, z, x, (1<<z)-1-y)
}
