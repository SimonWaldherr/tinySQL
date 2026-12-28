//go:build !tinysql_minimal

package engine

import (
	"fmt"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Each row has distinct text. A cached result for a single document cannot
// satisfy this workload. Verify all fields, including the nested array.
func BenchmarkDocumentFields(b *testing.B) {
	for _, tc := range []struct{ name, format string }{
		{"JSON", `{"id":%d,"place":{"city":"München","tags":["road","rail"]}}`},
		{"YAML", "id: %d\nplace: {city: München, tags: [road, rail]}"},
		{"TOML", "id = %d\n[place]\ncity = 'München'\ntags = ['road', 'rail']"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db := storage.NewDB()
			defer db.Close()
			table := storage.NewTable("docs", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
			const count = 1000
			for i := range count {
				table.Rows = append(table.Rows, []any{fmt.Sprintf(tc.format, i)})
			}
			if err := db.Put("default", table); err != nil {
				b.Fatal(err)
			}
			stmt := mustParse(fmt.Sprintf("SELECT %[1]s_GET(body,'id') AS id, %[1]s_GET(body,'place.city') AS city, %[1]s_GET(body,'place.tags[1]') AS tag FROM docs", tc.name))
			b.ReportAllocs()
			for b.Loop() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != count {
					b.Fatalf("read: %v", err)
				}
				for i, r := range rs.Rows {
					if r["city"] != "München" || r["tag"] != "rail" || (r["id"] != i && r["id"] != int64(i) && r["id"] != float64(i)) {
						b.Fatalf("row %d: %v", i, r)
					}
				}
			}
		})
	}
}
