//go:build !sqliteimport && !js && !wasm && !baremetal

package tiles_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/tiles"
)

func TestImportReportsMissingSQLiteTag(t *testing.T) {
	_, err := tiles.ImportMBTiles(context.Background(), "not-opened.mbtiles", "not-written.ttiles", nil)
	if !errors.Is(err, tiles.ErrSQLiteImportUnavailable) {
		t.Fatalf("ImportMBTiles error=%v, want ErrSQLiteImportUnavailable", err)
	}
}

func TestOpenMBTilesWithoutSQLite(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "test.mbtiles")
	if _, err := tiles.OpenMBTiles(ctx, path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	for _, suffix := range []string{"", "-wal", "-journal"} {
		if err := os.WriteFile(path+suffix, []byte("unfinished"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := tiles.OpenMBTiles(ctx, path); err == nil || errors.Is(err, tiles.ErrSQLiteImportUnavailable) {
			t.Fatal("expected file validation error", err)
		}
	}
}

func TestDefaultMBTilesFixture(t *testing.T) {
	path := os.Getenv("TINYSQL_MBTILES_FIXTURE")
	if path == "" {
		t.Skip("set TINYSQL_MBTILES_FIXTURE")
	}
	r, err := tiles.OpenMBTiles(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if value, ok, e := r.Metadata(t.Context(), "format"); e != nil || !ok || value == "" {
		t.Fatal(value, ok, e)
	}
}
