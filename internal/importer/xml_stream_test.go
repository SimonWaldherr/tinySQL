package importer

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestXMLStreamRows(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	src := `<root><row id="2"><a>one &amp; two</a><a>second</a><x k="ok"><y>yes</y></x></row><row id="3" later="late"/><row id="invalid" /><row id="4" /></root>`
	opts := &ImportOptions{SampleRecords: 2, BatchSize: 1, StrictTypes: true, PrimaryKey: "id"}
	result, err := ImportXML(t.Context(), db, "default", "items", strings.NewReader(src), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.RowsInserted != 3 || result.RowsSkipped != 1 || len(result.Errors) != 1 {
		t.Fatal(result)
	}
	table, err := db.Get("default", "items")
	if err != nil {
		t.Fatal(err)
	}
	want := [][]any{{"one & two", "second", 2, nil, `{"k":"ok","y":"yes"}`}, {nil, nil, 3, "late", nil}, {nil, nil, 4, nil, nil}}
	if !reflect.DeepEqual(table.Rows, want) {
		t.Fatalf("got %#v want %#v", table.Rows, want)
	}
}

func TestXMLFallbackAndValidation(t *testing.T) {
	for src, want := range map[string]map[string]any{
		`<root a="one"/>`:                 {"a": "one"},
		`<root> a <![CDATA[b]]> </root>`:  {"value": "a b"},
		`<root><a/><a/></root>`:           {"a": "", "a_2": ""},
		`<root><item> one </item></root>`: {"value": "one"},
	} {
		next, err := streamXMLRecords(strings.NewReader(src))
		if err != nil {
			t.Fatal(err)
		}
		got, err := next(nil)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: %#v %v", src, got, err)
		}
	}
	db := storage.NewDB()
	defer db.Close()
	table := storage.NewTable("items", []storage.Column{{Name: "id", Type: storage.IntType}}, false)
	table.Rows = [][]any{{42}}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int64{0, 26} {
		opts := &ImportOptions{Truncate: true, BatchSize: 1, SampleRecords: 1, MaxInputBytes: limit}
		_, err := ImportXML(t.Context(), db, "default", "items", strings.NewReader(`<root><row id="2"/><row id="3"/></wrong>`), opts)
		if err == nil || limit > 0 && !errors.Is(err, ErrInputTooLarge) {
			t.Fatalf("limit %d: %v", limit, err)
		}
		if !reflect.DeepEqual(table.Rows, [][]any{{42}}) {
			t.Fatal("invalid input changed table")
		}
	}
}
