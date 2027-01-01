package engine

import (
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Keep physical order independent of the coordinate index. The rectangle
// contains 73,728 matches, of which the client asks for one page.
func BenchmarkCoordinateIndexPage(b *testing.B) {
	table := storage.NewTable("tiles", []storage.Column{
		{Name: "z", Type: storage.IntType},
		{Name: "x", Type: storage.IntType},
		{Name: "y", Type: storage.IntType},
		{Name: "id", Type: storage.IntType},
	}, false)
	table.Rows = make([][]any, 256*512)
	for i := range table.Rows {
		id := i * 73 % len(table.Rows)
		table.Rows[i] = []any{int64(12), int64(id / 512), int64(id % 512), int64(id)}
	}
	if err := table.CreateSecondaryIndex("coordinates", []string{"z", "x", "y"}, true); err != nil {
		b.Fatal(err)
	}
	db := storage.NewDB()
	defer db.Close()
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	const query = "SELECT id FROM tiles WHERE z=12 AND x BETWEEN 32 AND 223 AND y BETWEEN 64 AND 447 ORDER BY "
	run := func(name string, db *storage.DB, sql string, first, step int64) {
		b.Run(name, func(b *testing.B) {
			stmt := mustParse(sql + " LIMIT 32 OFFSET 7")
			read := func() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != 32 || rs.Rows[0]["id"] != first || rs.Rows[31]["id"] != first+31*step {
					b.Fatalf("page %v, error %v", rs, err)
				}
			}
			read()
			b.ReportAllocs()
			for b.Loop() {
				read()
			}
		})
	}
	run("memory/asc", db, query+"x,y", 32*512+71, 1)
	run("memory/desc", db, query+"x DESC,y DESC", 223*512+440, -1)
	styles := storage.NewTable("styles", []storage.Column{{Name: "z", Type: storage.IntType}, {Name: "label", Type: storage.TextType}}, false)
	styles.Rows = [][]any{{int64(12), "detail"}}
	if err := db.Put("default", styles); err != nil {
		b.Fatal(err)
	}
	const join = "SELECT t.id AS id,t.x AS col,t.y AS rowno,s.label AS label FROM tiles t JOIN styles s ON t.z=s.z " +
		"WHERE t.z=12 AND t.x BETWEEN 32 AND 223 AND t.y BETWEEN 64 AND 447 ORDER BY col,rowno"
	run("memory/join", db, join, 32*512+71, 1)
	paged := openPagedSpatialFixture(b, table)
	run("paged/asc", paged, query+"x,y", 32*512+71, 1)
	run("paged/mixed", paged, query+"x,y DESC", 32*512+440, -1)
}
