//go:build !sqliteimport || js || wasm || baremetal

package tileartifact

import (
	"context"
)

func ImportMBTilesArtifact(context.Context, string, string, *MBTilesArtifactOptions) (*MBTilesArtifactResult, error) {
	return nil, ErrMBTilesArtifactSQLiteUnavailable
}
