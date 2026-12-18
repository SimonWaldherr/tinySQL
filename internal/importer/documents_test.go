package importer

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestDocumentJSONPrecisionAndSparseFields(t *testing.T) {
	records := []string{`{"id":9007199254740993}`, `{"late":{"n":9223372036854775807}}`, `{"id":2}`, `{}`}
	for _, src := range []string{"[" + strings.Join(records, ",") + "]", strings.Join(records, "\n")} {
		db := storage.NewDB()
		defer db.Close()
		result, err := ImportJSON(t.Context(), db, "default", "items", strings.NewReader(src), &ImportOptions{SampleRecords: 2, BatchSize: 1})
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(result.ColumnNames, []string{"id", "late"}) {
			t.Fatal(result)
		}
		table, err := db.Get("default", "items")
		if err != nil {
			t.Fatal(err)
		}
		if table.Rows[0][0] != int64(9007199254740993) || table.Rows[1][1] != `{"n":9223372036854775807}` || table.Rows[3][0] != nil {
			t.Fatalf("%#v", table.Rows)
		}
	}
}

func TestImportBSONFile(t *testing.T) {
	id := bson.Value{Type: 7, Raw: "123456789012"}
	stamp := time.UnixMilli(123456789).UTC()
	var src bytes.Buffer
	for i := range 4 {
		doc, err := bson.Encode(nil, []string{"_id", "data", "n", "text", "obj", "arr", "date"}, []any{id, []byte{byte(i), 255}, int64(9007199254740993), "001", map[string]any{"Mixed": true}, []any{1, 2}, stamp})
		if err != nil {
			t.Fatal(err)
		}
		src.Write(doc)
	}
	path := filepath.Join(t.TempDir(), "items.bson")
	if err := os.WriteFile(path, src.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	db := storage.NewDB()
	defer db.Close()
	result, err := ImportFile(t.Context(), db, "default", "", path, &ImportOptions{SampleRecords: 1, BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	if result.RowsInserted != 4 {
		t.Fatal(result)
	}
	table, err := db.Get("default", "items")
	if err != nil {
		t.Fatal(err)
	}
	for i, original := range table.Rows {
		row := append([]any(nil), original...)
		for _, j := range []int{1, 5} {
			row[j] = row[j].(bson.Value).String()
		}
		want := []any{id, "[1,2]", []byte{byte(i), 255}, stamp, int64(9007199254740993), `{"Mixed":true}`, "001"}
		if !reflect.DeepEqual([]any(row), want) {
			t.Fatalf("row=%#v want=%#v", row, want)
		}
	}
}

func TestBSONLimitsAndTruncation(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	doc, _ := bson.Encode(nil, []string{"id"}, []any{1})
	for _, data := range [][]byte{doc[:2], doc[:4], doc[:len(doc)-1], {4, 0, 0, 0}, {255, 255, 255, 127}, {5, 0, 0, 0, 1}, append(doc, doc[:4]...)} {
		if _, err := ImportBSON(t.Context(), db, "default", "items", bytes.NewReader(data), nil); err == nil {
			t.Fatalf("accepted %x", data)
		}
	}
	if _, err := ImportBSON(t.Context(), db, "default", "items", bytes.NewReader(doc), &ImportOptions{MaxRecordBytes: len(doc) - 1}); err == nil {
		t.Fatal("record limit ignored")
	}
	if _, err := ImportBSON(t.Context(), db, "default", "items", bytes.NewReader(doc), &ImportOptions{MaxInputBytes: 5}); !errors.Is(err, ErrInputTooLarge) {
		t.Fatal(err)
	}
}
