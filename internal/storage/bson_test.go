package storage

import (
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
	"github.com/SimonWaldherr/tinySQL/internal/storage/pager"
)

func TestBSONStorage(t *testing.T) {
	cols := []Column{{Name: "b", Type: BlobType}, {Name: "d", Type: JsonType}, {Name: "id", Type: TextType}}
	row := []any{bson.NewBinary(128, []byte{255, 0, 254}), bson.Value{Type: 3, Raw: "\x05\x00\x00\x00\x00"}, bson.Value{Type: 7, Raw: "123456789012"}}
	for _, create := range []func(string, bool) (*DiskBackend, error){NewDiskBackend, NewJSONBackend} {
		backend, err := create(t.TempDir(), false)
		if err != nil {
			t.Fatal(err)
		}
		defer backend.Close()
		tbl := NewTable("typed", cols, false)
		tbl.Rows = [][]any{row}
		if err := backend.SaveTable("default", tbl); err != nil {
			t.Fatal(err)
		}
		got, err := backend.LoadTable("default", "typed")
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got.Rows, tbl.Rows) {
			t.Fatalf("got %#v want %#v", got.Rows, tbl.Rows)
		}
	}
	data := pager.MarshalRow(row, nil)
	got, err := pager.UnmarshalRow(data)
	if err != nil || !reflect.DeepEqual(got, row) {
		t.Fatalf("got %#v: %v", got, err)
	}
	for i, v := range row {
		cell, err := pager.UnmarshalRowColumn(data, i)
		if err != nil || cell != v {
			t.Fatalf("column %d got %#v: %v", i, cell, err)
		}
	}
}
