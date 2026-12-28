package engine

import (
	"math"
	"math/big"
	"reflect"
	"sync"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestFullOrderedProjectionUsesColumns(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("report_items", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "label", Type: storage.TextType},
		{Name: "payload", Type: storage.BlobType},
		{Name: "weight", Type: storage.InterfaceType},
	}, false)
	table.Rows = [][]any{
		{3, "b", []byte{0xab}, int64(1<<53) + 1},
		{1, "a", nil, float64(1 << 53)},
		{5, nil, []byte{0xcd}, nil},
		{2, "b", []byte{}, big.NewRat(1<<53, 1)},
		{4, "b", []byte{0xff}, int64(1<<53) + 1},
		{7, "b", nil, math.NaN()},
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	const projection = `SELECT r.id AS "Report ID", r.label AS Label, r.payload AS Payload FROM report_items AS r`
	for _, tc := range []struct {
		name, query string
		columnar    bool
	}{
		{"typed order", projection + ` ORDER BY Label DESC NULLS FIRST, "Report ID"`, true},
		{"mixed order and ties", projection + ` ORDER BY r.weight DESC NULLS LAST, Label`, true},
		{"ordinals", projection + ` ORDER BY 2, 1 DESC`, true},
		{"empty", projection + ` WHERE r.id > 10 ORDER BY r.id, Label`, true},
		{"paged", projection + ` ORDER BY r.id, Label LIMIT 3`, true},
		{"paged with ties", projection + ` ORDER BY Label NULLS FIRST, r.id DESC LIMIT 2 OFFSET 2`, true},
		{"paged alias collision", `SELECT id AS x, label AS X FROM report_items ORDER BY id, label LIMIT 2`, false},
		{"computed projection", `SELECT r.id + 1 AS x, r.label FROM report_items AS r ORDER BY x, r.label`, false},
		{"colliding aliases", `SELECT r.id AS x, r.label AS X FROM report_items AS r ORDER BY r.id, r.label`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := NewParser(tc.query).ParseStatement()
			if err != nil {
				t.Fatal(err)
			}
			stmt := parsed.(*Select)
			want, err := Execute(t.Context(), db, "default", stmt)
			if err != nil {
				t.Fatal(err)
			}
			var guard sync.RWMutex
			rows, columns, err := ExecuteColumnarWithReadGuard(t.Context(), db, "default", stmt, &guard)
			if err != nil {
				t.Fatal(err)
			}
			if tc.columnar {
				wantColumns := columnarFromRows(want)
				if rows != nil || !reflect.DeepEqual(columns, &wantColumns) {
					t.Fatalf("got rows %v or columns %v, want columns %v", rows, columns, wantColumns)
				}
			} else if columns != nil || !reflect.DeepEqual(rows, want) {
				t.Fatalf("got rows %v or columns %v, want rows %v", rows, columns, want)
			}
		})
	}
}
