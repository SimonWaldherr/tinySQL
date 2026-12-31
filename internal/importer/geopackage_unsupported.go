//go:build js || wasm || baremetal

package importer

import (
	"context"
	"fmt"
	"io"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func InspectGeoPackage(ctx context.Context, filePath string) (*GeoPackageInfo, error) {
	return nil, fmt.Errorf("path-based GeoPackage import is unavailable on this platform")
}

func ImportGeoPackage(ctx context.Context, db *storage.DB, tenant, tableName, filePath string, opts *ImportOptions) (*ImportResult, error) {
	return nil, fmt.Errorf("path-based GeoPackage import is unavailable on this platform")
}

func ImportGeoPackageReader(ctx context.Context, db *storage.DB, tenant, tableName string, src io.Reader, opts *ImportOptions) (*ImportResult, error) {
	return nil, fmt.Errorf("path-based GeoPackage import is unavailable on this platform")
}
