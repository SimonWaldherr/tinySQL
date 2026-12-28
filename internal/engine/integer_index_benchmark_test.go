package engine

import (
	"fmt"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Each tenant has five rows per tick. The permutation keeps physical order
// independent of the index and makes ties cross both page boundaries.
func integerIndexFixture(tb testing.TB, n int, indexed bool) *storage.DB {
	tb.Helper()
	db := storage.NewDB()
	tb.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("events", []storage.Column{
		{Name: "tenant", Type: storage.TextType},
		{Name: "tick", Type: storage.IntType},
		{Name: "id", Type: storage.IntType},
	}, false)
	table.Rows = make([][]any, n)
	names := [...]string{"alpha", "beta", "gamma", "delta"}
	for i := range n {
		table.Rows[i] = []any{names[i%4], ((i / 4) * 73 % (n / 4)) / 5, i}
	}
	if indexed {
		if err := table.CreateSecondaryIndex("timeline", []string{"tenant", "tick"}, false); err != nil {
			tb.Fatal(err)
		}
	}
	if err := db.Put("default", table); err != nil {
		tb.Fatal(err)
	}
	return db
}

func BenchmarkIntegerIndexWindow(b *testing.B) {
	for _, n := range []int{100_000, 1_000_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			db := integerIndexFixture(b, n, true)
			lo, hi := n/200, n/25-1
			window := fmt.Sprintf(" FROM events WHERE tenant='beta' AND tick BETWEEN %d AND %d", lo, hi)
			for _, tc := range []struct {
				name, query string
				want, rows  int
			}{
				{"latest", "SELECT id, tick AS v FROM events WHERE tenant='beta' ORDER BY tick DESC LIMIT 20 OFFSET 7", n/20 - 2, 20},
				{"asc", "SELECT id, tick AS v" + window + " ORDER BY tick LIMIT 20 OFFSET 7", lo + 1, 20},
				{"desc", "SELECT id, tick AS v" + window + " ORDER BY tick DESC LIMIT 20 OFFSET 7", hi - 1, 20},
				{"extrema", "SELECT MIN(tick) AS low, MAX(tick) AS v" + window, hi, 1},
				{"summary", "SELECT COUNT(*) AS v, MIN(tick) AS low, MAX(tick) AS high" + window, (hi - lo + 1) * 5, 1},
			} {
				b.Run(tc.name, func(b *testing.B) {
					stmt := mustParse(tc.query)
					run := func() {
						rs, err := Execute(b.Context(), db, "default", stmt)
						if err != nil || len(rs.Rows) != tc.rows || rs.Rows[0]["v"] != tc.want {
							b.Fatalf("%s: %v, %v", tc.query, rs, err)
						}
					}
					run() // Warm the column profile and prepared plan.
					b.ReportAllocs()
					for b.Loop() {
						run()
					}
				})
			}
		})
	}
}

// A read following an append must observe the new key without rescanning
// historical rows just to establish that they still use integer encodings.
func BenchmarkIntegerIndexAppendRead(b *testing.B) {
	db := integerIndexFixture(b, 100_000, true)
	add := mustParse("INSERT INTO events VALUES ('beta', 100000, 42)")
	latest := mustParse("SELECT tick FROM events WHERE tenant='beta' ORDER BY tick DESC LIMIT 1")
	if _, err := Execute(b.Context(), db, "default", latest); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Execute(b.Context(), db, "default", add); err != nil {
			b.Fatal(err)
		}
		rs, err := Execute(b.Context(), db, "default", latest)
		if err != nil || len(rs.Rows) != 1 || rs.Rows[0]["tick"] != 100000 {
			b.Fatalf("%v %v", rs, err)
		}
	}
}

// Charge the first validation of the stored types on every iteration.
// Keep the table, secondary index and statement in memory.
func BenchmarkIntegerIndexColdProfile(b *testing.B) {
	db := integerIndexFixture(b, 1_000_000, true)
	stmt := mustParse("SELECT id, tick FROM events WHERE tenant='beta' ORDER BY tick DESC LIMIT 20 OFFSET 7")
	b.ReportAllocs()
	for b.Loop() {
		purgeNumericProfilesFor("events")
		rs, err := Execute(b.Context(), db, "default", stmt)
		if err != nil || len(rs.Rows) != 20 || rs.Rows[0]["tick"] != 49998 {
			b.Fatalf("%v %v", rs, err)
		}
	}
}
