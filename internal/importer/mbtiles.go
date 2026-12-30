//go:build sqliteimport && !js && !wasm && !baremetal

package importer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"

	_ "modernc.org/sqlite"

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

	src, err := sql.Open("sqlite", filePath)
	if err != nil {
		return nil, fmt.Errorf("open mbtiles: %w", err)
	}
	defer errutil.Close(src, &err, "close MBTiles source database")

	if err := importMBTilesMetadata(ctx, db, tenant, tableName+"_metadata", src, opts); err != nil {
		return nil, err
	}

	colNames := []string{"zoom_level", "tile_column", "tile_row", "tile_data", "tile_size", "tile_sha256", "tile_preview_base64"}
	colTypes := []storage.ColType{storage.IntType, storage.IntType, storage.IntType, storage.BlobType, storage.IntType, storage.TextType, storage.TextType}
	result := &ImportResult{Encoding: "binary", Errors: make([]string, 0), ColumnNames: colNames, ColumnTypes: colTypes}

	sqlRows, err := src.QueryContext(ctx, "SELECT zoom_level, tile_column, tile_row, tile_data FROM tiles")
	if err != nil {
		return nil, fmt.Errorf("query mbtiles tiles: %w", err)
	}
	defer errutil.Close(sqlRows, &err, "close MBTiles tile rows")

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

	var zoom, col, row int
	var tile []byte
	for sqlRows.Next() {
		if err := sqlRows.Scan(&zoom, &col, &row, &tile); err != nil {
			return nil, fmt.Errorf("scan mbtiles tile: %w", err)
		}
		var preview any
		if len(tile) <= mbtilesPreviewMaxBytes {
			preview = base64.StdEncoding.EncodeToString(tile)
		}
		rows = append(rows, []any{zoom, col, row, tile, len(tile), checksumBytes(tile), preview})
		if len(rows) >= batchSize {
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}
	if err := sqlRows.Err(); err != nil {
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
) (out *ImportResult, err error) {
	tmp, err := os.CreateTemp("", "tinysql-mbtiles-*.mbtiles")
	if err != nil {
		return nil, fmt.Errorf("create temp mbtiles: %w", err)
	}
	tmpName := tmp.Name()
	defer func() {
		if cleanupErr := os.Remove(tmpName); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("remove temporary MBTiles: %w", cleanupErr))
		}
	}()
	if _, err := io.Copy(tmp, src); err != nil {
		err = fmt.Errorf("write temp mbtiles: %w", err)
		errutil.Close(tmp, &err, "close temporary MBTiles")
		return nil, err
	}
	if err := tmp.Close(); err != nil {
		return nil, fmt.Errorf("close temp mbtiles: %w", err)
	}
	return ImportMBTiles(ctx, db, tenant, tableName, tmpName, opts)
}

func importMBTilesMetadata(ctx context.Context, db *storage.DB, tenant, tableName string, src *sql.DB, opts *ImportOptions) (err error) {
	if !mbtilesTableExists(ctx, src, "metadata") {
		return nil
	}

	colNames := []string{"name", "value"}
	colTypes := []storage.ColType{storage.TextType, storage.TextType}
	result := &ImportResult{Encoding: "utf-8", Errors: make([]string, 0), ColumnNames: colNames, ColumnTypes: colTypes}

	sqlRows, err := src.QueryContext(ctx, "SELECT name, value FROM metadata ORDER BY name")
	if err != nil {
		return fmt.Errorf("query mbtiles metadata: %w", err)
	}
	defer errutil.Close(sqlRows, &err, "close MBTiles metadata rows")

	rows := make([][]any, 0)
	for sqlRows.Next() {
		var name, value string
		if err := sqlRows.Scan(&name, &value); err != nil {
			return fmt.Errorf("scan mbtiles metadata: %w", err)
		}
		rows = append(rows, []any{name, value})
	}
	if err := sqlRows.Err(); err != nil {
		return fmt.Errorf("read mbtiles metadata: %w", err)
	}

	return insertTypedRows(ctx, db, tenant, tableName, colNames, colTypes, rows, opts, result)
}

func mbtilesTableExists(ctx context.Context, src *sql.DB, table string) bool {
	var name string
	err := src.QueryRowContext(ctx, "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1", table).Scan(&name)
	return err == nil
}
