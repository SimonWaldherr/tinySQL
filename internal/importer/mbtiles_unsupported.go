//go:build js || wasm || baremetal

package importer

import (
	"context"
	"fmt"
	"io"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ImportMBTiles reports that MBTiles import is unavailable on this target.
func ImportMBTiles(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	filePath string,
	opts *ImportOptions,
) (*ImportResult, error) {
	return nil, fmt.Errorf("MBTiles/SQLite import is unavailable on this target")
}

// ImportMBTilesReader reports that MBTiles import is unavailable on this target.
func ImportMBTilesReader(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	src io.Reader,
	opts *ImportOptions,
) (*ImportResult, error) {
	return nil, fmt.Errorf("MBTiles/SQLite import is unavailable on this target")
}

func ReadMBTilesMetadata(context.Context, string) ([][]any, error) {
	return nil, fmt.Errorf("MBTiles metadata is unavailable on this target")
}

func OpenMBTiles(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	filePath string,
	opts *OpenMBTilesOptions,
) (*OpenMBTilesResult, error) {
	return nil, fmt.Errorf("MBTiles/SQLite open is unavailable on this target")
}
