//go:build !sqliteimport && !js && !wasm && !baremetal

package tiles

import "context"

// OpenMBTiles uses the native reader in builds without sqliteimport.
func OpenMBTiles(ctx context.Context, path string) (MBTiles, error) {
	return OpenNativeMBTiles(ctx, path)
}
