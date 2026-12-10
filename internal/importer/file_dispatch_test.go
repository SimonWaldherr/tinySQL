package importer

import (
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestImportFileUppercaseCompressedTSV(t *testing.T) {
	path := filepath.Join(t.TempDir(), "readings.TSV.GZ")
	var contents bytes.Buffer
	zw := gzip.NewWriter(&contents)
	if _, err := zw.Write([]byte("label\tvalue\neast,west\t42\n")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, contents.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	db := storage.NewDB()
	result, err := ImportFile(t.Context(), db, "default", "readings", path, &ImportOptions{HeaderMode: "present"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Delimiter != '\t' || result.RowsInserted != 1 || len(result.ColumnNames) != 2 {
		t.Fatalf("unexpected import result %+v", result)
	}
}

func TestImportContentProbeKeepsBufferedInput(t *testing.T) {
	for name, data := range map[string]string{
		"json": " \n[{\"id\": 1}, {\"id\": 2}]",
		"xml":  " \n<rows><row id=\"1\"/><row id=\"2\"/></rows>",
		"csv":  "id,value\n1,a\n2,b\n",
	} {
		t.Run(name, func(t *testing.T) {
			db := storage.NewDB()
			result, err := importByContent(t.Context(), db, "default", "items", bytes.NewBufferString(data), &ImportOptions{HeaderMode: "present"})
			if err != nil {
				t.Fatal(err)
			}
			if result.RowsInserted != 2 {
				t.Fatalf("imported %d rows, want 2", result.RowsInserted)
			}
		})
	}
}
