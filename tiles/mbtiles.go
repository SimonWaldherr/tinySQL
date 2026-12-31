package tiles

import "context"

// MBTiles reads a finalized SQLite file directly. Native handles support
// concurrent lookups. A missing tile returns found=false without an error.
// Returned bytes belong to the caller. The file is not an audited tinySQL
// artifact.
type MBTiles interface {
	Close() error
	Metadata(ctx context.Context, name string) (value string, found bool, err error)
	// Lookup uses TMS as elsewhere in this package.
	Lookup(ctx context.Context, key Key) (Tile, bool, error)
	// LookupXYZ accepts a web map row and flips it once.
	LookupXYZ(ctx context.Context, z, x, y int) ([]byte, bool, error)
}
