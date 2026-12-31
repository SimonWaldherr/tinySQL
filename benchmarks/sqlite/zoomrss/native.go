//go:build !sqlite

package main

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
)

func openReader(path string, z int) (func(*result) error, func(), error) {
	ctx := context.Background()
	db, err := mbfile.OpenDatabase(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	return func(r *result) error { return mbfile.ScanTiles(ctx, db, []int{z}, r.add) }, func() { _ = db.Close() }, nil
}
