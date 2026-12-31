//go:build !sqliteimport && !js && !wasm && !baremetal

package tileartifact

import "context"

// LookupMBTilesTile reads a single XYZ tile from a finalized archive.
func LookupMBTilesTile(ctx context.Context, path string, z, x, y int) ([]byte, bool, error) {
	if err := validateTileCoordinate(z, x, y); err != nil {
		return nil, false, err
	}
	return lookupNativeTile(ctx, path, z, x, y)
}
