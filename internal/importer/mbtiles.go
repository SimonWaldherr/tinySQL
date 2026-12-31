//go:build !js && !wasm && !baremetal

package importer

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// mbtilesDefaultBatchSize is the tile batch size used by ImportMBTiles,
// OpenMBTiles and ExportMBTiles when the caller leaves BatchSize unset.
const mbtilesDefaultBatchSize = 1000

func checksumBytes(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

// mbtilesDefaultTableNames fills in "tiles" and "<tiles>_metadata" for
// whichever of the two names the caller left blank.
func mbtilesDefaultTableNames(tiles, metadata string) (string, string) {
	if tiles == "" {
		tiles = "tiles"
	}
	if metadata == "" {
		metadata = tiles + "_metadata"
	}
	return tiles, metadata
}

const mbtilesPreviewMaxBytes = 4096

// ImportMBTiles imports MBTiles tiles into tableName and metadata into
// tableName_metadata when the source database exposes a metadata table.
func ImportMBTiles(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	filePath string,
	opts *ImportOptions,
) (out *ImportResult, err error) {
	if opts == nil {
		opts = &ImportOptions{}
	}
	applyDefaults(opts)
	if err := checkArchiveSize(filePath, opts); err != nil {
		return nil, err
	}

	src, err := openMBTilesInput(ctx, filePath)
	if err != nil {
		return nil, fmt.Errorf("open mbtiles: %w", err)
	}
	defer errutil.Close(src, &err, "close MBTiles source database")

	if _, err := importMBTilesMetadata(ctx, db, tenant, tableName+"_metadata", src, opts); err != nil {
		return nil, err
	}

	colNames := []string{"zoom_level", "tile_column", "tile_row", "tile_data", "tile_size", "tile_sha256", "tile_preview_base64"}
	colTypes := []storage.ColType{storage.IntType, storage.IntType, storage.IntType, storage.BlobType, storage.IntType, storage.TextType, storage.TextType}
	result := &ImportResult{Encoding: "binary", Errors: make([]string, 0), ColumnNames: colNames, ColumnTypes: colTypes}

	// Tiles are inserted in bounded batches rather than collected into one slice
	// first. A tileset is the one import where that distinction decides whether
	// the operation is possible at all: a country-scale .mbtiles runs to many
	// gigabytes of tile blobs, and buffering them all before the first INSERT
	// needs the whole file resident. Only opts.BatchSize tiles are held now.
	//
	// insertTypedRows applies CreateTable and Truncate on every call, so those
	// run for the first batch only; later batches append.
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = mbtilesDefaultBatchSize
	}
	appendOpts := *opts
	appendOpts.CreateTable = false
	appendOpts.Truncate = false

	rows := make([][]any, 0, batchSize)
	batchOpts := opts
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		batchResult := &ImportResult{Encoding: "binary", Errors: make([]string, 0), ColumnNames: colNames, ColumnTypes: colTypes}
		if err := insertTypedRows(ctx, db, tenant, tableName, colNames, colTypes, rows, batchOpts, batchResult); err != nil {
			return err
		}
		result.RowsInserted += batchResult.RowsInserted
		result.RowsSkipped += batchResult.RowsSkipped
		result.Errors = append(result.Errors, batchResult.Errors...)
		// Reuse the buffer; the rows just handed over were copied into the table.
		rows = rows[:0]
		batchOpts = &appendOpts
		return nil
	}

	err = src.scan(ctx, nil, false, func(zoom, col, row int, tile []byte) error {
		var preview any
		if len(tile) <= mbtilesPreviewMaxBytes {
			preview = base64.StdEncoding.EncodeToString(tile)
		}
		rows = append(rows, []any{zoom, col, row, tile, len(tile), checksumBytes(tile), preview})
		if len(rows) >= batchSize {
			return flush()
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read mbtiles tiles: %w", err)
	}
	if err := flush(); err != nil {
		return nil, err
	}
	// An empty tileset still has to create the table, which no batch did.
	if result.RowsInserted == 0 && opts.CreateTable {
		if err := insertTypedRows(ctx, db, tenant, tableName, colNames, colTypes, nil, opts, result); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// ImportMBTilesReader imports MBTiles from an io.Reader by spooling it to a
// temporary SQLite file. This is useful for upload flows.
func ImportMBTilesReader(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	src io.Reader,
	opts *ImportOptions,
) (*ImportResult, error) {
	return importArchiveReader(ctx, src, opts, "mbtiles", func(path string) (*ImportResult, error) {
		return ImportMBTiles(ctx, db, tenant, tableName, path, opts)
	})
}

// Count row overhead too so empty keys cannot bypass the metadata budget.
func appendMBTilesMetadata(rows [][]any, name, value string, remaining *int) ([][]any, error) {
	*remaining -= len(name) + len(value) + 64
	if *remaining < 0 {
		return nil, errors.New("MBTiles metadata exceeds 4 MiB")
	}
	return append(rows, []any{name, value}), nil
}

// A scan owns the source handle for its duration. Only index-only reads
// may borrow tile bytes that stop being valid after the callback returns.
type mbtilesInput interface {
	io.Closer
	metadata(context.Context) ([][]any, error)
	scan(ctx context.Context, zooms []int, borrow bool, visit func(int, int, int, []byte) error) error
}

// ReadMBTilesMetadata avoids touching tile payloads for MBTILES_METADATA.
func ReadMBTilesMetadata(ctx context.Context, path string) (rows [][]any, err error) {
	src, err := openMBTilesInput(ctx, path)
	if err != nil {
		return nil, err
	}
	defer errutil.Close(src, &err, "close MBTiles source")
	return src.metadata(ctx)
}

func importMBTilesMetadata(ctx context.Context, db *storage.DB, tenant, tableName string, src mbtilesInput, opts *ImportOptions) (int64, error) {
	rows, err := src.metadata(ctx)
	if err != nil || rows == nil {
		return 0, err
	}
	names := []string{"name", "value"}
	types := []storage.ColType{storage.TextType, storage.TextType}
	result := &ImportResult{Encoding: "utf-8", ColumnNames: names, ColumnTypes: types}
	err = insertTypedRows(ctx, db, tenant, tableName, names, types, rows, opts, result)
	return result.RowsInserted, err
}
