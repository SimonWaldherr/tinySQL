//go:build js || wasm || baremetal

package tiles

import "context"

// OpenMBTiles is unavailable on these targets.
func OpenMBTiles(context.Context, string) (MBTiles, error) { return nil, ErrSQLiteImportUnavailable }
