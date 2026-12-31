//go:build sqlite

package main

import (
	"database/sql"
	"net/url"
	"runtime"

	_ "github.com/SimonWaldherr/tinySQL/extensions/sqlite"
)

func openReader(path string, zoom int) (func(*result) error, func(), error) {
	db, err := sql.Open("sqlite", "file:"+url.PathEscape(path)+"?mode=ro&immutable=1")
	if err != nil {
		return nil, nil, err
	}
	db.SetMaxIdleConns(runtime.GOMAXPROCS(0))
	stmt, err := db.Prepare("SELECT zoom_level,tile_column,tile_row,tile_data FROM tiles WHERE zoom_level=?")
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	scan := func(r *result) error {
		rows, err := stmt.Query(zoom)
		if err != nil {
			return err
		}
		defer rows.Close()
		var z, x, y int
		var data []byte
		for rows.Next() {
			if err := rows.Scan(&z, &x, &y, &data); err != nil {
				return err
			}
			if err := r.add(z, x, y, data); err != nil {
				return err
			}
		}
		return rows.Err()
	}
	return scan, func() { _ = stmt.Close(); _ = db.Close() }, nil
}

func openPoints(path string, workers int) (func(int, int, int) ([]byte, error), func(), error) {
	db, err := sql.Open("sqlite", "file:"+url.PathEscape(path)+"?mode=ro&immutable=1")
	if err != nil {
		return nil, nil, err
	}
	db.SetMaxOpenConns(workers)
	db.SetMaxIdleConns(workers)
	stmt, err := db.Prepare("SELECT tile_data FROM tiles WHERE zoom_level=? AND tile_column=? AND tile_row=?")
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	lookup := func(z, x, y int) ([]byte, error) {
		var data []byte
		err := stmt.QueryRow(z, x, y).Scan(&data)
		return data, err
	}
	return lookup, func() { _ = stmt.Close(); _ = db.Close() }, nil
}
