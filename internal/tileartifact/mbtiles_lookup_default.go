//go:build !sqliteimport && !js && !wasm && !baremetal

package tileartifact

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
)

func openTileSource(ctx context.Context, path string) (tileSource, error) {
	return mbfile.Open(ctx, path)
}
