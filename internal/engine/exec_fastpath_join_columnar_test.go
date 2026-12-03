package engine

import (
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestColumnarJoinMatchesRawProjection(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	left := storage.NewTable("report_rows", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "join_key", Type: storage.InterfaceType},
		{Name: "value", Type: storage.InterfaceType},
	}, false)
	keys := []any{0, int64(1), nil, 1}
	values := []any{nil, 2.5, "value", int64(1<<53) + 1}
	for i := range 3077 {
		key := keys[i%len(keys)]
		if i%127 == 1 {
			key = 2
		}
		left.Rows = append(left.Rows, []any{i, key, values[i%len(values)]})
	}
	right := storage.NewTable("report_labels", []storage.Column{
		{Name: "join_key", Type: storage.IntType},
		{Name: "payload", Type: storage.BlobType},
	}, false)
	right.Rows = [][]any{{0, []byte{0xab}}, {1, nil}, {2, []byte{0xcd}}}
	for _, table := range []*storage.Table{left, right} {
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
	}
	const query = `SELECT l.id AS "Report ID", r.payload AS Payload, l.value AS V
		FROM report_rows AS l JOIN report_labels AS r ON l.join_key = r.join_key`
	check := func(suffix string, expectExactCapacity bool) {
		t.Helper()
		stmt, err := NewParser(query + suffix).ParseStatement()
		if err != nil {
			t.Fatal(err)
		}
		rows, err := Execute(t.Context(), db, "default", stmt)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ExecuteColumnar(t.Context(), db, "default", stmt)
		want := columnarFromRows(rows)
		if err != nil || !reflect.DeepEqual(got, &want) {
			t.Fatalf("columnar JOIN differs from raw rows for %q: err=%v", suffix, err)
		}
		if expectExactCapacity {
			for i, col := range got.Values {
				if cap(col) != got.RowCount {
					t.Fatalf("column %d capacity = %d, want exact row count %d", i, cap(col), got.RowCount)
				}
			}
		}
	}
	check("", true)
	check(" WHERE r.join_key = 2", true)
	check(" WHERE r.join_key = 99", true)

	db.LockContentForWrite()
	right.Rows = append(right.Rows, []any{0, []byte{0xef}})
	right.Version++
	db.UnlockContentForWrite()
	check("", false)
}
