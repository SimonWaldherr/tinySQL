//go:build !tinysql_minimal

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	tsql "github.com/SimonWaldherr/tinySQL"
)

func TestDocumentOutputModes(t *testing.T) {
	db := tsql.NewDB()
	defer db.Close()
	for name, prefix := range map[string]string{"yaml": "- ", "toml": "[[rows]]"} {
		mode, err := parseOutputMode(name)
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		_, err = execute(t.Context(), db, &Config{Tenant: "default", Mode: mode}, "SELECT 'roads' AS layer", &out)
		if err != nil || !strings.HasPrefix(out.String(), prefix) || !strings.Contains(out.String(), "roads") {
			t.Fatalf("%s: %q, %v", name, out.String(), err)
		}
	}
}

func TestDocumentImportPath(t *testing.T) {
	db := tsql.NewDB()
	defer db.Close()
	file := filepath.Join(t.TempDir(), "map-data.json")
	if err := os.WriteFile(file, []byte(`{"data":{"items":[{"name":"roads"},{"name":"rivers"}]}}`), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := importFileCmd(t.Context(), db, "default", []string{file, "layers", "--record-path", "data.items"}, &out); err != nil || !strings.Contains(out.String(), "2 rows into layers") {
		t.Fatalf("import: %q, %v", out.String(), err)
	}
	out.Reset()
	if err := importFileCmd(t.Context(), db, "default", []string{file, "--record-path", "data.items"}, &out); err != nil || out.String() != "Imported 2 rows into map_data\n" {
		t.Fatalf("auto name: %q, %v", out.String(), err)
	}
}
