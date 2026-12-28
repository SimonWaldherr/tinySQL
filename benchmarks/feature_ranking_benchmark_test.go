package benchmarks

import (
	"cmp"
	"math/rand"
	"slices"
	"testing"
)

// Unindexed feature ranking and grid occupancy. Reference pages are sorted
// independently of SQL, including ties on both priority and count.
func BenchmarkMillionFeaturePages(b *testing.B) {
	const width = 128
	type feature struct{ x, y, priority, id int }
	type tile struct{ x, y, hits int }
	rng := rand.New(rand.NewSource(1729))
	rows := make([]feature, 1_000_000)
	tiles := make([]tile, width*width)
	for i := range rows {
		x, y := rng.Intn(width), rng.Intn(width)
		rows[i] = feature{x - 64, y, rng.Intn(10000), i}
		t := &tiles[x*width+y]
		t.x, t.y = x-64, y
		t.hits++
	}
	slices.SortFunc(tiles, func(a, b tile) int {
		return cmp.Or(cmp.Compare(b.hits, a.hits), cmp.Compare(a.x, b.x), cmp.Compare(a.y, b.y))
	})
	ordered := slices.Clone(rows)
	slices.SortFunc(ordered, func(a, b feature) int {
		return cmp.Or(cmp.Compare(b.priority, a.priority), cmp.Compare(a.id, b.id))
	})
	for _, e := range []struct{ name, driver, dsn string }{
		{"tinySQL", "tinysql", "mem://?tenant=default"},
		{"SQLite", "sqlite", ":memory:"},
	} {
		b.Run(e.name, func(b *testing.B) {
			db := openParity(b, e.driver, e.dsn)
			mustExec(b, db, "CREATE TABLE items (id INT, x INT, y INT, priority INT)")
			loadRetrievalRows(b, db, "(?,?,?,?)", func(args []any, i int) []any {
				f := rows[i]
				return append(args, i, f.x, f.y, f.priority)
			})
			for _, tc := range []struct {
				name, query string
				want        func(int) [3]int
			}{
				{"Order", "SELECT id,x,y FROM items ORDER BY priority DESC,id LIMIT 32 OFFSET 8", func(i int) [3]int {
					f := ordered[i+8]
					return [3]int{f.id, f.x, f.y}
				}},
				{"Group", "SELECT x,y,COUNT(*) AS hits FROM items GROUP BY x,y ORDER BY hits DESC,x,y LIMIT 32 OFFSET 8", func(i int) [3]int {
					t := tiles[i+8]
					return [3]int{t.x, t.y, t.hits}
				}},
			} {
				b.Run(tc.name, func(b *testing.B) {
					stmt, err := db.Prepare(tc.query)
					if err != nil {
						b.Fatal(err)
					}
					defer stmt.Close()
					read := func() {
						r, err := stmt.Query()
						if err != nil {
							b.Fatal(err)
						}
						defer r.Close()
						n := 0
						for r.Next() {
							var got [3]int
							if err := r.Scan(&got[0], &got[1], &got[2]); err != nil {
								b.Fatal(err)
							}
							if n >= 32 || got != tc.want(n) {
								b.Fatalf("unexpected result at %d: %v", n, got)
							}
							n++
						}
						if r.Err() != nil || n != 32 {
							b.Fatalf("rows %d, error %v", n, r.Err())
						}
					}
					read()
					b.ReportAllocs()
					for b.Loop() {
						read()
					}
				})
			}
		})
	}
}
