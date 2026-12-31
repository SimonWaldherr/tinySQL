package benchmarks

import (
	"database/sql"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
)

// BenchmarkPagedAutoSQLite compares read-only database/sql queries over
// identical wide rows and a unique secondary index on id. Files are created
// once, so the OS file cache can be warm. Each case opens a fresh connection
// and includes its first query. Fixture creation and preparation are untimed.
func BenchmarkPagedAutoSQLite(b *testing.B) {
	count := 32 << 10
	if os.Getenv("TINYSQL_BENCH_MILLION") == "1" {
		count = 1_000_000
	}
	dir := buildWideTable(b, count, true)
	var path string
	if sqlitetest.Available() {
		path = buildSQLiteWideTable(b, count)
	}
	tiny := "file:" + dir + "?mode=paged_index&read_only=1&max_memory_bytes=4MiB"
	for _, tc := range []pagedReadCase{
		{"top", "SELECT id, score FROM features WHERE tile = ? ORDER BY score DESC, id DESC LIMIT 10 OFFSET 4", 10, 1},
		{"groups", "SELECT tile, COUNT(*) FROM features GROUP BY tile ORDER BY tile", 16, 1},
		{"range", "SELECT id, score FROM features WHERE id BETWEEN ? AND ? ORDER BY id", 1024, 1},
		{"page", "SELECT id, score FROM features WHERE id BETWEEN ? AND ? ORDER BY id LIMIT 32", 32, 8},
		{"desc", "SELECT id, score FROM features WHERE id BETWEEN ? AND ? ORDER BY id DESC LIMIT 32 OFFSET 128", 32, 8},
		{"points", "SELECT id, score FROM features WHERE id = ?", 1, 128},
	} {
		for _, engine := range []struct{ name, driver, dsn string }{
			{"tinySQL-auto", "tinysql", tiny},
			{"tinySQL-default", "tinysql", tiny + "&io_profile=default"},
			{"SQLite", "sqlite", "file:" + path + "?mode=ro&immutable=1"},
		} {
			b.Run(tc.name+"/"+engine.name, func(b *testing.B) {
				db := openParity(b, engine.driver, engine.dsn)
				if engine.driver == "sqlite" {
					configureSQLiteRead(b, db)
				}
				stmt, err := db.Prepare(tc.query)
				if err != nil {
					b.Fatal(err)
				}
				defer stmt.Close()
				runtime.GC()
				b.ReportAllocs()
				probe := 3
				cpu := benchmarkCPUTime()
				for b.Loop() {
					for range tc.queries {
						tc.check(b, stmt, count, probe)
						probe = (probe + 7919) % count
					}
				}
				reportRetrievalCPU(b, cpu)
				b.ReportMetric(float64(tc.queries), "queries/op")
				b.ReportMetric(float64(tc.rows*tc.queries), "rows/op")
			})
		}
	}
}

type pagedReadCase struct {
	name, query   string
	rows, queries int
}

func (tc pagedReadCase) check(b *testing.B, stmt *sql.Stmt, count, probe int) {
	var args []any
	switch tc.name {
	case "top":
		args = []any{probe % 16}
	case "range":
		probe %= count - tc.rows + 1
		args = []any{probe, probe + tc.rows - 1}
	case "page", "desc":
		const span = 8192
		probe %= count - span + 1
		args = []any{probe, probe + span - 1}
	case "points":
		args = []any{probe}
	}
	rows, err := stmt.Query(args...)
	if err != nil {
		b.Fatal(err)
	}
	n := 0
	for rows.Next() {
		var a, v int
		if err := rows.Scan(&a, &v); err != nil {
			b.Fatal(err)
		}
		id := probe + n
		if tc.name == "desc" {
			id = probe + 8191 - 128 - n
		}
		if tc.name == "top" {
			id = count - (n+5)*16 + probe%16
		}
		wantA, wantV := id, id/64
		if tc.name == "groups" {
			wantA, wantV = n, count/16
		}
		if a != wantA || v != wantV {
			b.Fatalf("row %d: got (%d,%d), want (%d,%d)", n, a, v, wantA, wantV)
		}
		n++
	}
	if err := rows.Err(); err != nil || n != tc.rows {
		b.Fatalf("got %d rows, want %d: %v", n, tc.rows, err)
	}
}

func configureSQLiteRead(b *testing.B, db *sql.DB) {
	b.Helper()
	mustExec(b, db, "PRAGMA cache_size = -4096")
	mustExec(b, db, "PRAGMA mmap_size = 0")
	for key, want := range map[string]int{"page_size": 8192, "cache_size": -4096, "mmap_size": 0} {
		var got int
		if err := db.QueryRow("PRAGMA " + key).Scan(&got); err != nil || got != want {
			b.Fatalf("SQLite %s=%d, want %d: %v", key, got, want, err)
		}
	}
}

func buildSQLiteWideTable(b *testing.B, count int) string {
	b.Helper()
	path := filepath.Join(b.TempDir(), "features.sqlite")
	db := openParity(b, "sqlite", path)
	mustExec(b, db, "PRAGMA page_size = 8192")
	mustExec(b, db, "CREATE TABLE features (id INTEGER, payload BLOB, tile INTEGER, score INTEGER)")
	mustExec(b, db, "CREATE UNIQUE INDEX by_id ON features(id)")
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	insert, err := tx.Prepare("INSERT INTO features VALUES (?, ?, ?, ?)")
	if err != nil {
		b.Fatal(err)
	}
	wideRowBatches(count, func(batch [][]any) {
		for _, row := range batch {
			if _, err := insert.Exec(row...); err != nil {
				b.Fatal(err)
			}
		}
	})
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	return path
}
