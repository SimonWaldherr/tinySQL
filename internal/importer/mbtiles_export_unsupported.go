//go:build !sqliteimport || js || wasm || baremetal

package importer

import (
	"context"
	"fmt"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ExportMBTiles reports that MBTiles export requires the sqliteimport build tag.
func ExportMBTiles(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	filePath string,
	opts *ExportMBTilesOptions,
) (*ExportMBTilesResult, error) {
	return nil, fmt.Errorf("MBTiles/SQLite export requires the sqliteimport build tag and a registered SQLite driver")
}
