//go:build !sqliteimport && !js && !wasm && !baremetal

package importer

import "context"

func openGeoPackage(ctx context.Context, path string) (geoPackageSource, error) {
	return openNativeGeoPackage(ctx, path)
}
