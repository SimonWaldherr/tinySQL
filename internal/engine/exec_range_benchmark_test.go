package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Reuse the parsed statement and warm derived table state before timing.
func BenchmarkLargeTableAccess(b *testing.B) {
	for _, test := range []struct{ name, sql string }{
		{"Cursor", "SELECT id, val FROM samples WHERE id > 95000 ORDER BY id LIMIT 32"},
		{"Range", "SELECT COUNT(*), MIN(id), MAX(id) FROM samples WHERE id BETWEEN 40000 AND 60000"},
		{"Scan", "SELECT id, val FROM samples WHERE id BETWEEN 95000 AND 95031"},
		{"Grouped", "SELECT val, SUM(id) FROM samples WHERE id BETWEEN 90000 AND 92000 GROUP BY val"},
		{"Summary", "SELECT COUNT(*), MIN(id), MAX(id) FROM samples"},
		{"Update", "UPDATE samples SET val = val + 1 WHERE id IN (98765, 20, 77, 80000, 501, 92044, 1532, 7102)"},
	} {
		b.Run(test.name, func(b *testing.B) {
			db := storage.NewDB()
			defer db.Close()
			table := storage.NewTable("samples", []storage.Column{
				{Name: "id", Type: storage.IntType, Affinity: storage.AffinityInteger, Constraint: storage.PrimaryKey},
				{Name: "val", Type: storage.IntType},
			}, false)
			table.Rows = make([][]any, 100000)
			for i := range table.Rows {
				table.Rows[i] = []any{i, i % 256}
			}
			if err := db.Put("default", table); err != nil {
				b.Fatal(err)
			}
			if _, err := Execute(b.Context(), db, "default", mustParse(test.sql)); err != nil {
				b.Fatal(err)
			}
			runBench(b, db, test.sql)
		})
	}
}

func BenchmarkInsertMixedBatch(b *testing.B) {
	db := storage.NewDB()
	defer db.Close()
	const schema = "CREATE TABLE samples (id INT PRIMARY KEY, label TEXT, weight FLOAT)"
	if _, err := Execute(b.Context(), db, "default", mustParse(schema)); err != nil {
		b.Fatal(err)
	}
	var sql strings.Builder
	sql.WriteString("INSERT INTO samples VALUES ")
	for i := range 4096 {
		if i > 0 {
			sql.WriteByte(',')
		}
		fmt.Fprintf(&sql, "(%d, 'sample', 0.75)", i)
	}
	stmt := mustParse(sql.String())
	table, _ := db.Get("default", "samples")
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Execute(b.Context(), db, "default", stmt); err != nil {
			b.Fatal(err)
		}
		if len(table.Rows) != 4096 {
			b.Fatal(len(table.Rows))
		}
		table.Rows = nil
		invalidateConstraintIndexes(table)
	}
}
