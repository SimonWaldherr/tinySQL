//go:build sqliteimport && !js && !wasm && !baremetal

package importer

import (
	"context"
	"database/sql"
	"sort"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/sqliteconn"
)

type sqliteMBTiles struct{ *sql.DB }

func openMBTilesInput(ctx context.Context, path string) (mbtilesInput, error) {
	if !sqliteconn.Available() {
		return openNativeMBTiles(ctx, path)
	}
	db, err := sqliteconn.OpenArchive(path)
	if err != nil {
		return nil, err
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return sqliteMBTiles{db}, nil
}

func (src sqliteMBTiles) metadata(ctx context.Context) (out [][]any, err error) {
	var exists bool
	if err := src.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='metadata' COLLATE NOCASE AND type IN ('table','view'))").Scan(&exists); err != nil || !exists {
		return nil, err
	}
	rows, err := src.QueryContext(ctx, "SELECT name,value FROM metadata ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer errutil.Close(rows, &err, "close MBTiles metadata rows")
	remaining := 4 << 20
	out = make([][]any, 0)
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return nil, err
		}
		out, err = appendMBTilesMetadata(out, name, value, &remaining)
		if err != nil {
			return nil, err
		}
	}
	return out, rows.Err()
}

func (src sqliteMBTiles) scan(ctx context.Context, zooms []int, borrow bool, visit func(int, int, int, []byte) error) (err error) {
	query, args := mbtilesTileQuery(zooms)
	rows, err := src.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer errutil.Close(rows, &err, "close MBTiles tile rows")
	var z, x, y int
	var data []byte
	var raw sql.RawBytes
	var dest any = &data
	if borrow {
		dest = &raw
	}
	for rows.Next() {
		if err := rows.Scan(&z, &x, &y, dest); err != nil {
			return err
		}
		if borrow {
			data = raw
		}
		if err := visit(z, x, y, data); err != nil {
			return err
		}
	}
	return rows.Err()
}

// mbtilesTileQuery builds the tile SELECT, restricting zoom levels in SQL so the
// source database does the filtering rather than the caller reading and
// discarding.
//
// tile_data is always selected: its length and hash are reported even when the
// payload is not retained, and those are what make an index-only view useful.
func mbtilesTileQuery(levels []int) (string, []any) {
	const base = "SELECT zoom_level, tile_column, tile_row, tile_data FROM tiles"
	if len(levels) == 0 {
		return base, nil
	}
	zooms := append([]int(nil), levels...)
	sort.Ints(zooms)
	placeholders := make([]string, 0, len(zooms))
	args := make([]any, 0, len(zooms))
	seen := make(map[int]bool, len(zooms))
	for _, z := range zooms {
		if seen[z] {
			continue
		}
		seen[z] = true
		placeholders = append(placeholders, "?")
		args = append(args, z)
	}
	return base + " WHERE zoom_level IN (" + strings.Join(placeholders, ", ") + ")", args
}
