//go:build sqliteimport && !js && !wasm && !baremetal

package sqlite_test

import (
	"path/filepath"
	"testing"

	tinysql "github.com/SimonWaldherr/tinySQL"
	_ "github.com/SimonWaldherr/tinySQL/extensions/sqlite"
)

// Exercise the public API from a separate module without a workspace overlay.
func TestSQLiteRegistration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cities.sqlite")
	db, err := tinysql.OpenDB(tinysql.StorageConfig{Path: path, Mode: tinysql.ModeSQLite})
	check(t, err)
	_, err = tinysql.ExecScript(t.Context(), db, "default", `
		CREATE TABLE cities (id INT PRIMARY KEY, name TEXT);
		INSERT INTO cities VALUES (1, 'Wien');
	`)
	closeErr := db.Close()
	check(t, err)
	check(t, closeErr)

	var name string
	err = openSQLite(t, path).QueryRow("SELECT name FROM cities WHERE id=1").Scan(&name)
	check(t, err)
	if name != "Wien" {
		t.Fatalf("read back %q", name)
	}
}
