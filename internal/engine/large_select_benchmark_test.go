package engine

import (
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkLargeSelect(b *testing.B) {
	const count = 1_000_000
	db := storage.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("large_events", []storage.Column{
		{Name: "sequence", Type: storage.IntType},
		{Name: "tag", Type: storage.TextType},
	}, false)
	table.Rows = make([][]any, count)
	for i := range table.Rows {
		table.Rows[i] = []any{i, "event"}
	}
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	b.Run("latest-page", func(b *testing.B) {
		stmt := mustParse(`SELECT sequence, tag FROM large_events ORDER BY sequence DESC LIMIT 20 OFFSET 500000`)
		if _, err := Execute(b.Context(), db, "default", stmt); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			result, err := Execute(b.Context(), db, "default", stmt)
			if err != nil || len(result.Rows) != 20 || result.Rows[0]["sequence"] != 499999 {
				b.Fatalf("unexpected page: %v, %v", result, err)
			}
		}
	})
	b.Run("columnar-scan", func(b *testing.B) {
		stmt := mustParse(`SELECT sequence, tag FROM large_events`)
		b.ReportAllocs()
		for b.Loop() {
			result, err := ExecuteColumnar(b.Context(), db, "default", stmt)
			if err != nil || result.RowCount != count || result.Values[0][count-1] != count-1 {
				b.Fatal("unexpected columnar result", err)
			}
		}
	})
	b.Run("columnar-tail", func(b *testing.B) {
		stmt := mustParse(`SELECT sequence, tag FROM large_events OFFSET 999980`)
		b.ReportAllocs()
		for b.Loop() {
			result, err := ExecuteColumnar(b.Context(), db, "default", stmt)
			if err != nil || result.RowCount != 20 || result.Values[0][0] != count-20 {
				b.Fatal("unexpected columnar result", err)
			}
		}
	})
}
