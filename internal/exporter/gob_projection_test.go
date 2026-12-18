package exporter

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

func TestGOBProjectedRowsConcurrent(t *testing.T) {
	for i := range 8 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			for n := range 24 {
				key := fmt.Sprintf("Key_%d_%d", i, n)
				src := engine.Row{fmt.Sprintf("key_%d_%d", i, n): i, "hidden": true}
				rs := &engine.ResultSet{Cols: []string{key}, Rows: []engine.Row{src, {}}}
				var out bytes.Buffer
				if err := ExportGOB(&out, rs); err != nil {
					t.Fatal(err)
				}
				var got struct {
					Cols []string
					Rows []map[string]any
				}
				if err := gob.NewDecoder(&out).Decode(&got); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got.Rows, []map[string]any{{key: i}, {key: nil}}) || !reflect.DeepEqual(got.Cols, rs.Cols) || src["hidden"] != true {
					t.Fatalf("projection leaked values: %#v", got)
				}
			}
		})
	}
}

func TestGOBProjectedCells(t *testing.T) {
	blob := bson.NewBinary(0x80, []byte{0xff, 0})
	doc := json.RawMessage(`{"a":1}`)
	rs := &engine.ResultSet{Cols: []string{"Blob", "Doc"}, Rows: []engine.Row{{"blob": blob, "doc": doc}}}
	if err := ExportGOB(bsonShortWriter{}, rs); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write: %v", err)
	}
	var out bytes.Buffer
	if err := ExportGOB(&out, rs); err != nil {
		t.Fatal(err)
	}
	var got engine.ResultSet
	if err := gob.NewDecoder(&out).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Rows, []engine.Row{{"Blob": blob, "Doc": doc}}) {
		t.Fatalf("lost types: %#v", got)
	}
	out.Reset()
	if err := ExportCSV(&out, rs, Options{BinaryEncoding: "hex"}); err != nil {
		t.Fatal(err)
	}
	if out.String() != "Blob,Doc\nhex:ff00,\"{\"\"a\"\":1}\"\n" {
		t.Fatal(out.String())
	}
	out.Reset()
	if err := ExportSQL(&out, rs, "items"); err != nil {
		t.Fatal(err)
	}
	if out.String() != "INSERT INTO items (Blob, Doc) VALUES (X'FF00', '{\"a\":1}');\n" {
		t.Fatal(out.String())
	}
}
