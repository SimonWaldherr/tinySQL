//go:build sqliteimport && !js && !wasm && !baremetal

package tileartifact

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"

	_ "modernc.org/sqlite"
)

// An immutable SQLite handle ignores the WAL. Only accept completed snapshots.
func openSQLiteSource(path string) (*sql.DB, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return nil, errors.New("expected a nonempty MBTiles file")
	}
	if wal, err := os.Stat(path + "-wal"); err == nil {
		if wal.Size() > 0 {
			return nil, errors.New("MBTiles source has a nonempty WAL, checkpoint it before opening")
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	return sql.Open("sqlite", "file:"+url.PathEscape(path)+"?mode=ro&immutable=1&_pragma=trusted_schema(0)")
}

// SQLiteSource keeps a single immutable handle for exact TMS reads.
type SQLiteSource struct {
	db       *sql.DB
	lookup   *sql.Stmt
	metadata bool
}

func OpenSQLiteSource(ctx context.Context, path string) (*SQLiteSource, error) {
	db, err := openSQLiteSource(path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	fail := func(err error) (*SQLiteSource, error) { return nil, errors.Join(err, db.Close()) }
	var flat, normalized, meta bool
	err = db.QueryRowContext(ctx, `SELECT
 EXISTS(SELECT 1 FROM sqlite_schema WHERE name='tiles' AND type='table'),
 (SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('map','images'))=2,
 EXISTS(SELECT 1 FROM sqlite_schema WHERE name='metadata' AND type IN ('table','view'))`).Scan(&flat, &normalized, &meta)
	if err != nil {
		return fail(err)
	}
	// Some archives have only a tiles view. Prefer the actual map/images
	// tables when available so a broken reference cannot become a false miss.
	query := "SELECT tile_data FROM tiles WHERE zoom_level=? AND tile_column=? AND tile_row=? LIMIT 2"
	if normalized && !flat {
		query = `SELECT i.tile_data FROM map m LEFT JOIN images i ON i.tile_id=m.tile_id
 WHERE m.zoom_level=? AND m.tile_column=? AND m.tile_row=? LIMIT 2`
	}
	// modernc may defer preparing the SQL until the first execution.
	if _, err := db.ExecContext(ctx, "EXPLAIN "+query, 0, 0, 0); err != nil {
		return fail(err)
	}
	stmt, err := db.PrepareContext(ctx, query)
	if err != nil {
		return fail(err)
	}
	return &SQLiteSource{db: db, lookup: stmt, metadata: meta}, nil
}

func (s *SQLiteSource) Close() error { return errors.Join(s.lookup.Close(), s.db.Close()) }

func (s *SQLiteSource) Metadata(ctx context.Context, name string) (string, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	if !s.metadata {
		return "", false, nil
	}
	var v string
	err := s.db.QueryRowContext(ctx, "SELECT value FROM metadata WHERE name=?", name).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return v, err == nil, err
}

func (s *SQLiteSource) LookupTile(ctx context.Context, z, x, y int) ([]byte, bool, error) {
	if err := validateTileCoordinate(z, x, y); err != nil {
		return nil, false, err
	}
	rows, err := s.lookup.QueryContext(ctx, z, x, y)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, false, rows.Err()
	}
	var data []byte
	if err := rows.Scan(&data); err != nil {
		return nil, false, err
	}
	if len(data) == 0 {
		return nil, false, fmt.Errorf("MBTiles missing or empty image at TMS %d/%d/%d", z, x, y)
	}
	if rows.Next() {
		return nil, false, fmt.Errorf("duplicate MBTiles coordinate %d/%d/%d", z, x, y)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return data, true, nil
}

// LookupXYZ converts from web coordinates only after validating the zoom.
func (s *SQLiteSource) LookupXYZ(ctx context.Context, z, x, y int) ([]byte, bool, error) {
	if err := validateTileCoordinate(z, x, y); err != nil {
		return nil, false, err
	}
	return s.LookupTile(ctx, z, x, (1<<z)-1-y)
}
