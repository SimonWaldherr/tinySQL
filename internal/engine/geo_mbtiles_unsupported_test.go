//go:build !sqliteimport || js || wasm || baremetal

package engine

import (
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// The functions should report a missing file on native targets and an
// unavailable operation on targets without file access.
func TestMBTilesFunctionsRejectMissingFile(t *testing.T) {
	db := storage.NewDB()
	execExpectError(t, db, `SELECT MBTILES_TILE('nonexistent.mbtiles', 1, 0, 0) AS v`)
	execExpectError(t, db, `SELECT * FROM MBTILES_TILES('nonexistent.mbtiles')`)
	execExpectError(t, db, `SELECT * FROM MBTILES_METADATA('nonexistent.mbtiles')`)
}
