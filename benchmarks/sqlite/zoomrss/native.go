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

func openPoints(path string, _ int) (func(int, int, int) ([]byte, error), func(), error) {
	ctx := context.Background()
	reader, err := mbfile.Open(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	lookup := func(z, x, y int) ([]byte, error) {
		data, _, err := reader.LookupTile(ctx, z, x, y)
		return data, err
	}
	return lookup, func() { _ = reader.Close() }, nil
}
