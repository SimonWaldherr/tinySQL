//go:build sqliteimport && !js && !wasm && !baremetal

package importer

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
	"github.com/SimonWaldherr/tinySQL/internal/sqliteconn"
)

// A registered driver can also resolve feature views and SQLite extensions.
type sqlGeoPackage struct{ *sql.DB }

func openGeoPackage(ctx context.Context, path string) (geoPackageSource, error) {
	if !sqliteconn.Available() {
		return openNativeGeoPackage(ctx, path)
	}
	db, err := sqliteconn.OpenArchive(path)
	if err != nil {
		return nil, fmt.Errorf("open GeoPackage: %w", err)
	}
	return sqlGeoPackage{db}, nil
}

func (source sqlGeoPackage) header(ctx context.Context) (int64, int, error) {
	var appID int64
	var version int
	if err := source.QueryRowContext(ctx, "PRAGMA application_id").Scan(&appID); err != nil {
		return 0, 0, fmt.Errorf("read GeoPackage application_id: %w", err)
	}
	if err := source.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return 0, 0, fmt.Errorf("read GeoPackage user_version: %w", err)
	}
	return appID, version, nil
}

func (source sqlGeoPackage) columns(ctx context.Context, table string) (columns []mbfile.Column, err error) {
	rows, err := source.QueryContext(ctx, `SELECT name, type, pk FROM pragma_table_info(?) ORDER BY cid`, table)
	if err != nil {
		return nil, fmt.Errorf("read GeoPackage table %q columns: %w", table, err)
	}
	defer errutil.Close(rows, &err, "close GeoPackage column rows")
	for rows.Next() {
		var column mbfile.Column
		if err := rows.Scan(&column.Name, &column.Type, &column.PK); err != nil {
			return nil, fmt.Errorf("scan GeoPackage table %q columns: %w", table, err)
		}
		columns = append(columns, column)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("GeoPackage table %q has no columns", table)
	}
	return columns, nil
}

func (source sqlGeoPackage) scan(ctx context.Context, table string, columns []mbfile.Column, visit func([]any) error) (err error) {
	// Some drivers eagerly parse DATETIME values, losing the precision
	// and offset of the original GeoPackage text, including last_change.
	fields := make([]string, len(columns))
	for i, col := range columns {
		field := quoteSQLiteIdentifier(col.Name)
		switch strings.ToUpper(strings.TrimSpace(col.Type)) {
		case "DATE", "DATETIME", "TIMESTAMP":
			field = "CAST(" + field + " AS TEXT)"
		}
		fields[i] = field
	}
	query := "SELECT " + strings.Join(fields, ",") + " FROM " + quoteSQLiteIdentifier(table)
	rows, err := source.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer errutil.Close(rows, &err, "close GeoPackage rows")
	values, dest := make([]any, len(columns)), make([]any, len(columns))
	for i := range values {
		dest[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		if err := visit(values); err != nil {
			return err
		}
	}
	return rows.Err()
}

func quoteSQLiteIdentifier(identifier string) string {
	return `"` + strings.ReplaceAll(identifier, `"`, `""`) + `"`
}
