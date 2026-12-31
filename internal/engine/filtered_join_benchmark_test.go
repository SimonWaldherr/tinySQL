package engine

import (
	"database/sql"
	"fmt"
	"os"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Both engines receive identical records, including a unique tick within
// each tenant so SQLite and tinySQL have a total ordering for each page.
func filteredJoinFixture(tb testing.TB, n int) (*storage.DB, *sql.DB) {
	tb.Helper()
	sqlitetest.Require(tb)
	db := storage.NewDB()
	tb.Cleanup(func() { _ = db.Close() })
	sqlite, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		tb.Fatal(err)
	}
	sqlite.SetMaxOpenConns(1)
	tb.Cleanup(func() { _ = sqlite.Close() })
	tx, err := sqlite.Begin()
	if err != nil {
		tb.Fatal(err)
	}
	defer tx.Rollback()
	for _, ddl := range []string{
		"CREATE TABLE readings (tenant TEXT, tick INT, device INT, kind INT, label TEXT, priority INT)",
		"CREATE TABLE devices (id INTEGER PRIMARY KEY, zone TEXT)",
	} {
		if _, err := tx.Exec(ddl); err != nil {
			tb.Fatal(err)
		}
		if _, err := Execute(tb.Context(), db, "default", mustParse(ddl)); err != nil {
			tb.Fatal(err)
		}
	}
	load := func(tableName, query string, size int, row func(int) []any) {
		table, err := db.Get("default", tableName)
		if err != nil {
			tb.Fatal(err)
		}
		stmt, err := tx.Prepare(query)
		if err != nil {
			tb.Fatal(err)
		}
		defer stmt.Close()
		table.Rows = make([][]any, size)
		for i := range size {
			table.Rows[i] = row(i)
			if _, err := stmt.Exec(table.Rows[i]...); err != nil {
				tb.Fatal(err)
			}
		}
		table.Version++
	}
	load("devices", "INSERT INTO devices VALUES(?,?)", 1024, func(i int) []any {
		return []any{i, []string{"east", "west", "central"}[i%3]}
	})
	load("readings", "INSERT INTO readings VALUES(?,?,?,?,?,?)", n, func(i int) []any {
		return []any{[]string{"north", "south", "west", "east"}[i%4], (i / 4) * 73 % (n / 4), (i / 4) * 19 % 1024, i % 11, []string{"rail-main", "road", "water"}[i%3], i % 9}
	})
	const idx = "CREATE INDEX timeline ON readings(tenant,tick)"
	if _, err := tx.Exec(idx); err != nil {
		tb.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		tb.Fatal(err)
	}
	if _, err := Execute(tb.Context(), db, "default", mustParse(idx)); err != nil {
		tb.Fatal(err)
	}
	return db, sqlite
}

func filteredJoinQueries(n int) []struct{ name, sql string } {
	filter := fmt.Sprintf(" WHERE e.tenant='north' AND e.tick BETWEEN %d AND %d AND e.kind IN (1,3,7) AND (e.label LIKE 'rail%%' OR e.priority >= 6)", n/20, n/5)
	join := " FROM readings e JOIN devices d ON e.device=d.id" + filter + " AND d.zone IN ('east','west')"
	const page = " ORDER BY stamp DESC LIMIT 20 OFFSET 7"
	return []struct{ name, sql string }{
		{"filter", "SELECT e.tick AS stamp,e.label AS name FROM readings e" + filter + page},
		{"join", "SELECT e.tick AS stamp,d.zone AS name" + join + page},
		{"rank", "SELECT e.tick AS stamp,d.zone AS name" + join + " ORDER BY name,stamp DESC LIMIT 20 OFFSET 7"},
		{"group", "SELECT COUNT(*) AS stamp,d.zone AS name" + join + " GROUP BY d.zone ORDER BY name"},
	}
}

func sqliteFilteredRows(stmt *sql.Stmt) ([]Row, error) {
	rows, err := stmt.Query()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Row
	for rows.Next() {
		var stamp int
		var name string
		if err := rows.Scan(&stamp, &name); err != nil {
			return nil, err
		}
		out = append(out, Row{"stamp": stamp, "name": name})
	}
	return out, rows.Err()
}

func BenchmarkFilteredJoinSQLite(b *testing.B) {
	n := 100_000
	if os.Getenv("TINYSQL_BENCH_MILLION") == "1" {
		n = 1_000_000
	}
	db, sqlite := filteredJoinFixture(b, n)
	for _, tc := range filteredJoinQueries(n) {
		stmt := mustParse(tc.sql)
		ref, err := sqlite.Prepare(tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = ref.Close() })
		want, err := sqliteFilteredRows(ref)
		if err != nil || len(want) == 0 {
			b.Fatalf("%s: %v", tc.name, err)
		}
		got, err := Execute(b.Context(), db, "default", stmt)
		if err != nil || !reflect.DeepEqual(got.Rows, want) {
			b.Fatalf("%s: %v, %v; want %v", tc.name, got, err, want)
		}
		prefix := fmt.Sprintf("%d/%s/", n, tc.name)
		b.Run(prefix+"tinySQL", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != len(want) {
					b.Fatal(err)
				}
			}
		})
		b.Run(prefix+"SQLite", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rows, err := sqliteFilteredRows(ref)
				if err != nil || len(rows) != len(want) {
					b.Fatal(err)
				}
			}
		})
	}
}
