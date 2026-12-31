//go:build sqliteimport && !js && !wasm && !baremetal

package tileartifact

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
	"github.com/SimonWaldherr/tinySQL/internal/sqliteconn"
)

func openTileSource(ctx context.Context, path string) (tileSource, error) {
	if !sqliteconn.Available() {
		return mbfile.Open(ctx, path)
	}
	return OpenSQLiteSource(ctx, path)
}
