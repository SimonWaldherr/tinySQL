package engine

import (
	"context"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// BenchmarkSysFunctionsQuery covers virtual-table materialization, which every
// sys.* query pays; sys.functions is the largest of these tables.
func BenchmarkSysFunctionsQuery(b *testing.B) {
	db := storage.NewDB()
	for _, tc := range []struct{ name, sql string }{
		{"unaliased", "SELECT name, function_type FROM sys.functions ORDER BY name"},
		{"aliased", "SELECT f.name FROM sys.functions f WHERE f.function_type = 'AGGREGATE'"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stmt, err := NewParser(tc.sql).ParseStatement()
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				rs, err := Execute(context.Background(), db, "default", stmt)
				if err != nil || len(rs.Rows) == 0 {
					b.Fatalf("query: %v", err)
				}
			}
		})
	}
}
