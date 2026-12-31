//go:build !js && !wasm && !baremetal

package importer

// Query an existing .mbtiles file without copying the whole tileset.
//
// ImportMBTiles duplicates every tile into tinySQL, which is right for a small
// tileset and impossible for a continental one. The options here make the useful
// middle ground reachable:
//
//   - Zooms restricts the read to selected zoom levels. Tile counts grow 4x per
//     level, so zooms 0-8 together are ~0.4% of a z0-14 tileset.
//   - WithoutTileData reads only the addressing columns plus each tile's size and
//     hash, giving a tile *index*. That is small even for a huge tileset and is
//     what coverage, integrity and duplicate-detection queries actually need.
//   - MaxTiles is a guard rail so a mistaken open fails fast instead of eating
//     memory.
//
// The source file is opened read-only and never modified.

import (
	"context"
	"errors"
	"fmt"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func applyOpenDefaults(opts *OpenMBTilesOptions) {
	opts.TilesTable, opts.MetadataTable = mbtilesDefaultTableNames(opts.TilesTable, opts.MetadataTable)
}

// OpenMBTiles exposes an existing .mbtiles file as queryable tinySQL tables
// without importing the whole tileset.
//
// The metadata table is always read in full: it is a handful of rows and is what
// tells a caller the tileset's format, bounds and zoom range.
func OpenMBTiles(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	filePath string,
	opts *OpenMBTilesOptions,
) (out *OpenMBTilesResult, err error) {
	if opts == nil {
		opts = &OpenMBTilesOptions{}
	}
	applyOpenDefaults(opts)
	if tenant == "" {
		tenant = "default"
	}

	// Check both destinations before replacing either table.
	for _, name := range []string{opts.MetadataTable, opts.TilesTable} {
		if err := db.CheckTableWrite(tenant, name, false); err != nil {
			return nil, fmt.Errorf("open mbtiles: %q: %w", name, err)
		}
	}
	src, err := openMBTilesInput(ctx, filePath)
	if err != nil {
		return nil, fmt.Errorf("open mbtiles: %w", err)
	}
	defer errutil.Close(src, &err, "close MBTiles source")

	result := &OpenMBTilesResult{MinZoom: -1, MaxZoom: -1}

	importOpts := &ImportOptions{CreateTable: true, Truncate: true}
	applyDefaults(importOpts)
	result.MetadataExposed, err = importMBTilesMetadata(ctx, db, tenant, opts.MetadataTable, src, importOpts)
	if err != nil {
		return nil, err
	}

	colNames := []string{"zoom_level", "tile_column", "tile_row", "tile_size", "tile_sha256"}
	colTypes := []storage.ColType{storage.IntType, storage.IntType, storage.IntType, storage.IntType, storage.TextType}
	if !opts.WithoutTileData {
		colNames = append(colNames, "tile_data")
		colTypes = append(colTypes, storage.BlobType)
	}

	batchSize := mbtilesDefaultBatchSize
	// Not applyDefaults(appendOpts): its CreateTable heuristic ("enable it
	// when neither CreateTable nor Truncate is explicitly set") cannot tell
	// this struct's explicit false apart from an unset field, and would flip
	// CreateTable back to true here -- which is exactly what appendOpts
	// exists to say "no" to for every batch after the first. See the same
	// reasoning in insertTypedRows (geodata_helpers.go), which no longer
	// calls applyDefaults for this reason. BatchSize needs no default here:
	// insertTypedRows supplies its own when unset.
	appendOpts := &ImportOptions{CreateTable: false, Truncate: false}
	batchOpts := &ImportOptions{CreateTable: true, Truncate: true}

	rows := make([][]any, 0, batchSize)
	current := batchOpts
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		res := &ImportResult{Encoding: "binary", ColumnNames: colNames, ColumnTypes: colTypes}
		if err := insertTypedRows(ctx, db, tenant, opts.TilesTable, colNames, colTypes, rows, current, res); err != nil {
			return err
		}
		rows = rows[:0]
		current = appendOpts
		return nil
	}

	limit := errors.New("MBTiles row limit reached")
	err = src.scan(ctx, opts.Zooms, opts.WithoutTileData, func(zoom, col, row int, data []byte) error {
		if opts.MaxTiles > 0 && result.TilesExposed >= opts.MaxTiles {
			return limit
		}
		out := make([]any, len(colNames))
		out[0], out[1], out[2], out[3], out[4] = zoom, col, row, len(data), checksumBytes(data)
		if !opts.WithoutTileData {
			out[5] = data
		}
		rows = append(rows, out)

		result.TilesExposed++
		if result.MinZoom < 0 || zoom < result.MinZoom {
			result.MinZoom = zoom
		}
		if zoom > result.MaxZoom {
			result.MaxZoom = zoom
		}
		if len(rows) >= batchSize {
			return flush()
		}
		return nil
	})
	if errors.Is(err, limit) {
		result.Truncated = true
	} else if err != nil {
		return nil, fmt.Errorf("open mbtiles: read tiles: %w", err)
	}
	if err := flush(); err != nil {
		return nil, err
	}
	// Create the (empty) table even when no tile matched, so a query against it
	// returns no rows rather than "table not found".
	if result.TilesExposed == 0 {
		res := &ImportResult{Encoding: "binary", ColumnNames: colNames, ColumnTypes: colTypes}
		if err := insertTypedRows(ctx, db, tenant, opts.TilesTable, colNames, colTypes, nil, batchOpts, res); err != nil {
			return nil, err
		}
	}
	if opts.ReadOnly {
		if err := db.RestrictTables(tenant, storage.AccessReadOnly, opts.TilesTable, opts.MetadataTable); err != nil {
			return nil, err
		}
	}
	return result, nil
}
