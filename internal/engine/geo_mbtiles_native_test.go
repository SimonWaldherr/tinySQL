//go:build !js && !wasm && !baremetal

package engine

import (
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestMBTilesArchiveSQL(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	const archive = "'../mbfile/testdata/flat.mbtiles'"
	// XYZ 4/2/12 maps to TMS 4/2/3.
	rs := execSQL(t, db, "SELECT MBTILES_TILE("+archive+", 4, 2, 12) AS tile, MBTILES_TILE("+archive+", 4, 15, 15) AS missing")
	if data, ok := rs.Rows[0]["tile"].([]byte); !ok || string(data) != "0023" || rs.Rows[0]["missing"] != nil {
		t.Fatalf("point lookup: %v", rs.Rows)
	}
	rs = execSQL(t, db, "SELECT * FROM MBTILES_METADATA("+archive+")")
	if len(rs.Rows) != 1 || rs.Rows[0]["name"] != "format" || rs.Rows[0]["value"] != "png" {
		t.Fatalf("metadata: %v", rs.Rows)
	}
	rs = execSQL(t, db, "SELECT * FROM MBTILES_TILES("+archive+", 0, 0)")
	if len(rs.Rows) != 1 || rs.Rows[0]["zoom_level"] != 0 || rs.Rows[0]["tile_size"] != 1 {
		t.Fatalf("zoom filter: %v", rs.Rows)
	}
}
