//go:build sqliteimport && !js && !wasm && !baremetal

package tiles

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/sqliteconn"
	"github.com/SimonWaldherr/tinySQL/internal/tileartifact"
)

type mbtilesReader struct{ *tileartifact.SQLiteSource }

// OpenMBTiles opens a finalized SQLite archive read-only without copying
// tiles. Close the reader before replacing the file.
func OpenMBTiles(ctx context.Context, path string) (MBTiles, error) {
	if !sqliteconn.Available() {
		return OpenNativeMBTiles(ctx, path)
	}
	src, err := tileartifact.OpenSQLiteSource(ctx, path)
	if err != nil {
		return nil, err
	}
	return &mbtilesReader{src}, nil
}

func (r *mbtilesReader) Lookup(ctx context.Context, k Key) (Tile, bool, error) {
	data, found, err := r.LookupTile(ctx, k.Z, k.X, k.Y)
	if !found || err != nil {
		return Tile{}, false, err
	}
	return Tile{Key: k, Data: data}, true, nil
}
