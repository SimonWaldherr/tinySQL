package fourengines

import (
	"database/sql"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/SimonWaldherr/tinySQL/driver"
	"github.com/go-sql-driver/mysql"
	_ "github.com/mattn/go-sqlite3"
	_ "modernc.org/sqlite"
)

const (
	factCount = 16_384
	buckets   = 64
	series    = 4
	ticks     = 1500
	lookback  = 512
)

type engine struct {
	name, driver, dsn string
	valueType         string
}

func engines() []engine {
	server := mysql.NewConfig()
	server.User = "root"
	server.Net = "unix"
	server.Addr = os.Getenv("BENCH_MARIADB_SOCKET")
	server.DBName = "crossbench"
	server.Timeout = 5 * time.Second
	server.ReadTimeout, server.WriteTimeout = 30*time.Second, 30*time.Second
	return []engine{
		{"tinySQL", "tinysql", "mem://?tenant=default", "FLOAT"},
		{"SQLite-C", "sqlite3", ":memory:", "REAL"},
		{"SQLite-modernc", "sqlite", ":memory:", "REAL"},
		{"MariaDB", "mysql", server.FormatDSN(), "DOUBLE"},
	}
}

func (e engine) open(tb testing.TB) *sql.DB {
	tb.Helper()
	if e.driver == "mysql" && os.Getenv("BENCH_MARIADB_SOCKET") == "" {
		tb.Skip("set BENCH_MARIADB_SOCKET to a local socket with database crossbench")
	}
	db, err := sql.Open(e.driver, e.dsn)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.Ping(); err != nil {
		tb.Fatal(err)
	}
	if e.name == "MariaDB" {
		exec(tb, db, "SET SESSION query_cache_type=OFF")
	}
	return db
}

func (e engine) create(tb testing.TB, db *sql.DB, table string) {
	tb.Helper()
	if e.name == "MariaDB" {
		exec(tb, db, "CREATE TEMPORARY TABLE "+table+" ENGINE=InnoDB")
		return
	}
	exec(tb, db, "CREATE TABLE "+table)
}

func exec(tb testing.TB, db *sql.DB, query string) {
	tb.Helper()
	if _, err := db.Exec(query); err != nil {
		tb.Fatalf("%s: %v", query, err)
	}
}

func prepare(tb testing.TB, db *sql.DB, query string) *sql.Stmt {
	tb.Helper()
	stmt, err := db.Prepare(query)
	if err != nil {
		tb.Fatalf("%s: %v", query, err)
	}
	tb.Cleanup(func() { _ = stmt.Close() })
	return stmt
}

func placeholders(rows, width int) string {
	row := "(" + strings.Repeat("?,", width-1) + "?)"
	return strings.Repeat(row+",", rows-1) + row
}

func seed(tb testing.TB, db *sql.DB, table string, rows, width int, values func(int, []any)) {
	tb.Helper()
	tx, err := db.Begin()
	if err != nil {
		tb.Fatal(err)
	}
	defer tx.Rollback()
	const batch = 128
	bulk, err := tx.Prepare("INSERT INTO " + table + " VALUES " + placeholders(batch, width))
	if err != nil {
		tb.Fatal(err)
	}
	defer bulk.Close()
	args := make([]any, batch*width)
	base := 0
	for ; base+batch <= rows; base += batch {
		for i := range batch {
			values(base+i, args[i*width:(i+1)*width])
		}
		if _, err := bulk.Exec(args...); err != nil {
			tb.Fatalf("seed %s row %d: %v", table, base, err)
		}
	}
	if tail := rows - base; tail != 0 {
		for i := range tail {
			values(base+i, args[i*width:(i+1)*width])
		}
		if _, err := tx.Exec("INSERT INTO "+table+" VALUES "+placeholders(tail, width), args[:tail*width]...); err != nil {
			tb.Fatalf("seed %s row %d: %v", table, base, err)
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatal(err)
	}
}

func score(id int) int { return (id*17+13)%1021 - 510 }

const (
	groupQuery = "SELECT bucket, COUNT(*) AS n, SUM(score) AS total FROM facts GROUP BY bucket ORDER BY bucket"
	joinQuery  = `SELECT f.id, d.factor, f.score FROM facts f
		JOIN dim d ON f.bucket = d.bucket WHERE f.id >= ? AND f.id < ? ORDER BY f.id`
)

func seedFacts(tb testing.TB, db *sql.DB, e engine) {
	tb.Helper()
	e.create(tb, db, "facts (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, score INTEGER NOT NULL)")
	seed(tb, db, "facts", factCount, 3, func(id int, v []any) {
		v[0], v[1], v[2] = id, id%buckets, score(id)
	})
	exec(tb, db, "CREATE INDEX facts_bucket_id ON facts (bucket, id)")
	e.create(tb, db, "dim (bucket INTEGER PRIMARY KEY, factor INTEGER NOT NULL)")
	seed(tb, db, "dim", buckets, 2, func(id int, v []any) {
		v[0], v[1] = id, id*3+1
	})
}

func TestVersions(t *testing.T) {
	for _, e := range engines() {
		t.Run(e.name, func(t *testing.T) {
			if e.name == "tinySQL" {
				return
			}
			db := e.open(t)
			if e.name == "MariaDB" {
				var version string
				if err := db.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
					t.Fatal(err)
				}
				t.Log(version)
				return
			}
			var version, source string
			if err := db.QueryRow("SELECT sqlite_version(), sqlite_source_id()").Scan(&version, &source); err != nil {
				t.Fatal(err)
			}
			t.Log(version, source)
		})
	}
}

func BenchmarkFourEngines(b *testing.B) {
	for _, e := range engines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			seedFacts(b, db, e)
			b.Run("PointPK", func(b *testing.B) { point(b, db) })
			b.Run("Range32", func(b *testing.B) { scanRange(b, db) })
			b.Run("Group64", func(b *testing.B) { group(b, db) })
			b.Run("Join256", func(b *testing.B) { join(b, db) })

			e.create(b, db, "metrics (series VARCHAR(24) NOT NULL, tick INTEGER NOT NULL, binary_value "+e.valueType+", decimal_value "+e.valueType+")")
			var labels [series]string
			for i := range labels {
				labels[i] = fmt.Sprintf("sensor-%d", i)
			}
			seed(b, db, "metrics", series*ticks, 4, func(id int, v []any) {
				sensor, tick := id/ticks, id%ticks
				x := float64(tick%113 - 36 + sensor*8)
				v[0], v[1], v[2], v[3] = labels[sensor], tick, x/8, x/10
			})
			b.Run("ForecastBinary6000", func(b *testing.B) { forecast(b, db, labels, "binary_value", 8) })
			b.Run("ForecastDecimal6000", func(b *testing.B) { forecast(b, db, labels, "decimal_value", 10) })

			e.create(b, db, "writes (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)")
			b.Run("Insert100Rollback", func(b *testing.B) { insertRollback(b, db) })
		})
	}
}

func point(b *testing.B, db *sql.DB) {
	stmt := prepare(b, db, "SELECT score FROM facts WHERE id = ?")
	id, got := 0, 0
	b.ReportAllocs()
	for b.Loop() {
		id = (id + 7919) & (factCount - 1)
		if err := stmt.QueryRow(id).Scan(&got); err != nil || got != score(id) {
			b.Fatalf("id %d: score %d, want %d (%v)", id, got, score(id), err)
		}
	}
}

func scanRange(b *testing.B, db *sql.DB) {
	stmt := prepare(b, db, "SELECT id, score FROM facts WHERE bucket = ? AND id >= ? ORDER BY id LIMIT 32")
	var id, value, lower, bucket int
	check := func(rows *sql.Rows, i int) {
		want := lower + bucket + i*buckets
		if err := rows.Scan(&id, &value); err != nil || id != want || value != score(want) {
			b.Fatalf("row %d: (%d,%d), want (%d,%d) (%v)", i, id, value, want, score(want), err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		bucket = (bucket + 29) % buckets
		lower = (lower + 13*buckets) % (factCount / 2)
		consume(b, stmt, 32, check, bucket, lower)
	}
}

func group(b *testing.B, db *sql.DB) {
	stmt := prepare(b, db, groupQuery)
	var sums [buckets]int
	for id := range factCount {
		sums[id%buckets] += score(id)
	}
	var bucket, count, total int
	check := func(rows *sql.Rows, i int) {
		if err := rows.Scan(&bucket, &count, &total); err != nil || bucket != i || count != factCount/buckets || total != sums[i] {
			b.Fatalf("bucket %d: (%d,%d,%d), want (%d,%d,%d) (%v)", i, bucket, count, total, i, factCount/buckets, sums[i], err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		consume(b, stmt, buckets, check)
	}
}

func join(b *testing.B, db *sql.DB) {
	stmt := prepare(b, db, joinQuery)
	const span = 256
	var id, factor, value, lower int
	check := func(rows *sql.Rows, i int) {
		want := lower + i
		if err := rows.Scan(&id, &factor, &value); err != nil || id != want || factor != (want%buckets)*3+1 || value != score(want) {
			b.Fatalf("row %d: (%d,%d,%d), want id %d (%v)", i, id, factor, value, want, err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		lower = (lower + 7*span) % factCount
		consume(b, stmt, span, check, lower, lower+span)
	}
}

func forecast(b *testing.B, db *sql.DB, labels [series]string, column string, divisor float64) {
	stmt := prepare(b, db, `SELECT series, tick, AVG(`+column+`) OVER (
		PARTITION BY series ORDER BY tick ROWS BETWEEN 512 PRECEDING AND 1 PRECEDING)
		FROM metrics ORDER BY series, tick`)
	var expected [series * ticks]float64
	for sensor := range series {
		for tick := 1; tick < ticks; tick++ {
			start := max(0, tick-lookback)
			var total float64
			for prev := start; prev < tick; prev++ {
				total += float64(prev%113-36+sensor*8) / divisor
			}
			expected[sensor*ticks+tick] = total / float64(tick-start)
		}
	}
	var label string
	var tick int
	var value sql.NullFloat64
	check := func(rows *sql.Rows, i int) {
		if err := rows.Scan(&label, &tick, &value); err != nil || label != labels[i/ticks] || tick != i%ticks ||
			value.Valid != (tick > 0) || value.Valid && (math.IsNaN(value.Float64) || math.Abs(value.Float64-expected[i]) > 1e-10) {
			b.Fatalf("row %d: (%s,%d,%+v), want (%s,%d,%g) (%v)", i, label, tick, value, labels[i/ticks], i%ticks, expected[i], err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		consume(b, stmt, len(expected), check)
	}
}

func consume(b *testing.B, stmt *sql.Stmt, count int, check func(*sql.Rows, int), args ...any) {
	rows, err := stmt.Query(args...)
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()
	i := 0
	for ; rows.Next(); i++ {
		if i >= count {
			b.Fatalf("more than %d rows", count)
		}
		check(rows, i)
	}
	if err := rows.Err(); err != nil || i != count {
		b.Fatalf("read %d rows, want %d (%v)", i, count, err)
	}
}

func insertRollback(b *testing.B, db *sql.DB) {
	const count = 100
	stmt := prepare(b, db, "INSERT INTO writes VALUES "+placeholders(count, 2))
	var args [count * 2]any
	for i := range count {
		args[2*i], args[2*i+1] = i, score(i)
	}
	b.ReportAllocs()
	for b.Loop() {
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		result, err := tx.Stmt(stmt).Exec(args[:]...)
		rollbackErr := tx.Rollback()
		if err != nil || rollbackErr != nil {
			b.Fatalf("insert: %v, rollback: %v", err, rollbackErr)
		}
		if n, err := result.RowsAffected(); err != nil || n != count {
			b.Fatalf("inserted %d rows, want %d (%v)", n, count, err)
		}
	}
	var remaining int
	if err := db.QueryRow("SELECT COUNT(*) FROM writes").Scan(&remaining); err != nil || remaining != 0 {
		b.Fatalf("rollback left %d rows (%v)", remaining, err)
	}
}
