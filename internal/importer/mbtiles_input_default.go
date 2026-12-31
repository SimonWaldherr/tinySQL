//go:build !sqliteimport && !js && !wasm && !baremetal

package importer

import "context"

func openMBTilesInput(ctx context.Context, path string) (mbtilesInput, error) {
	return openNativeMBTiles(ctx, path)
}
