//go:build !sqliteimport || js || wasm || baremetal

package tiles

import "context"

// OpenMBTiles requires the optional sqliteimport build tag on native systems.
func OpenMBTiles(context.Context, string) (MBTiles, error) { return nil, ErrSQLiteImportUnavailable }
