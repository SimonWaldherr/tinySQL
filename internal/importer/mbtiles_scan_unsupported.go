//go:build js || wasm || baremetal

package importer

import (
	"context"
	"errors"
)

func ScanMBTiles(context.Context, string, []int, func(int, int, int, []byte) error) error {
	return errors.New("MBTiles/SQLite open is unavailable on this target")
}
