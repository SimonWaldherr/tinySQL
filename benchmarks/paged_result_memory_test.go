package benchmarks

import (
	"database/sql"
	"encoding/binary"
	"os"
	"runtime"
	"testing"
)

// BenchmarkPagedResultMemory measures the live heap while a database/sql
// result is open. The GC samples are separate from the timed traversals.
func BenchmarkPagedResultMemory(b *testing.B) {
	count := 32 << 10
	if os.Getenv("TINYSQL_BENCH_MILLION") == "1" {
		count = 1_000_000
	}
	dir := buildWideTable(b, count, true)
	for _, tc := range []struct {
		name, columns, order string
		n                    int
	}{
		{"ids", "id, score", "ASC", count},
		{"blobs", "id, payload", "ASC", 32 << 10},
		{"reverse", "id, payload", "DESC", 32 << 10},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db := openParity(b, "tinysql", "file:"+dir+"?mode=paged_index&read_only=1&max_memory_bytes=4MiB&io_profile=default")
			stmt, err := db.Prepare("SELECT " + tc.columns + " FROM features WHERE id BETWEEN ? AND ? ORDER BY id " + tc.order)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Close()
			query := func() *sql.Rows {
				rows, err := stmt.Query(0, tc.n-1)
				if err != nil {
					b.Fatal(err)
				}
				return rows
			}
			heap := func() int64 {
				runtime.GC()
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				return int64(m.HeapAlloc)
			}
			before := heap()
			rows := query()
			if !rows.Next() {
				b.Fatalf("first row: %v", rows.Err())
			}
			delta := heap() - before
			if err := rows.Close(); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				rows := query()
				var id, score int64
				var data sql.RawBytes
				var second any = &score
				if tc.name != "ids" {
					second = &data
				}
				n := 0
				for rows.Next() {
					if err := rows.Scan(&id, second); err != nil {
						b.Fatal(err)
					}
					want := n
					if tc.order == "DESC" {
						want = tc.n - 1 - n
					}
					if int(id) != want || (tc.name == "ids" && score != id/64) || (tc.name != "ids" && (len(data) != 1024 || binary.LittleEndian.Uint64(data) != uint64(id))) {
						b.Fatalf("invalid row %d: id=%d", n, id)
					}
					n++
				}
				if rows.Err() != nil || n != tc.n {
					b.Fatalf("got %d rows: %v", n, rows.Err())
				}
			}
			b.ReportMetric(float64(delta), "first-row-heap-B")
			b.ReportMetric(float64(tc.n), "rows/op")
		})
	}
}
