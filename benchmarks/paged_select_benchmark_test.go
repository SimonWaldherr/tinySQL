package benchmarks

import (
	"encoding/binary"
	"os"
	"runtime"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Build a wide, unindexed table in batches. Run each case in a fresh
// process to separate peak process RSS from allocation volume per query.
func BenchmarkPagedWideRows(b *testing.B) {
	count := 1 << 17
	if os.Getenv("TINYSQL_BENCH_MILLION") == "1" {
		count = 1_000_000
	}
	for _, tc := range []struct {
		name, query string
	}{
		{"top", "SELECT id, score FROM features WHERE tile = 3 ORDER BY score DESC, id DESC LIMIT 10 OFFSET 4"},
		{"groups", "SELECT tile, COUNT(*) AS n FROM features GROUP BY tile ORDER BY tile"},
		{"page", "SELECT score, COUNT(*) AS n FROM features GROUP BY score ORDER BY score DESC LIMIT 10"},
		{"count", "SELECT COUNT(*) FROM features"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dir := buildWideRows(b, count)
			db := openParity(b, "tinysql", "file:"+dir+"?mode=paged_index&read_only=1&max_memory_bytes=2MiB")
			stmt, err := db.Prepare(tc.query)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Close()
			runtime.GC()
			b.ReportAllocs()
			cpu := benchmarkCPUTime()
			for b.Loop() {
				if tc.name == "count" {
					var got int
					if err := stmt.QueryRow().Scan(&got); err != nil || got != count {
						b.Fatalf("count=%d, error=%v", got, err)
					}
					continue
				}
				rows, err := stmt.Query()
				if err != nil {
					b.Fatal(err)
				}
				n := 0
				for rows.Next() {
					var a, v int
					if err := rows.Scan(&a, &v); err != nil {
						b.Fatal(err)
					}
					if tc.name == "top" {
						id := count - (n+5)*16 + 3
						if a != id || v != id/64 {
							b.Fatalf("rank %d: got (%d,%d), want (%d,%d)", n, a, v, id, id/64)
						}
					} else if tc.name == "page" {
						if a != count/64-1-n || v != 64 {
							b.Fatalf("page %d: got (%d,%d)", n, a, v)
						}
					} else if a != n || v != count/16 {
						b.Fatalf("group %d: got (%d,%d)", n, a, v)
					}
					n++
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
				if tc.name == "groups" && n != 16 || tc.name != "groups" && n != 10 {
					b.Fatalf("unexpected result size %d", n)
				}
			}
			reportRetrievalCPU(b, cpu)
			b.ReportMetric(float64(count), "rows")
			if rss := benchmarkPeakRSSBytes(); rss > 0 {
				b.ReportMetric(float64(rss)/(1<<20), "peak-MiB")
			}
		})
	}
}

func buildWideRows(b *testing.B, count int) string {
	return buildWideTable(b, count, false)
}

func buildWideTable(b *testing.B, count int, indexed bool) string {
	b.Helper()
	dir := b.TempDir()
	builder, err := storage.OpenPagedArtifactBuilder(dir, 8<<20, 0)
	if err != nil {
		b.Fatal(err)
	}
	defer builder.Close()
	b.Logf("automatic I/O profile on the fixture volume: %s", builder.BackendStats().IOProfile)
	table := storage.NewTable("features", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "payload", Type: storage.BlobType},
		{Name: "tile", Type: storage.IntType},
		{Name: "score", Type: storage.IntType},
	}, false)
	if indexed {
		if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
			b.Fatal(err)
		}
	}
	if err := builder.Backend().SaveTable("default", table); err != nil {
		b.Fatal(err)
	}
	wideRowBatches(count, func(block [][]any) {
		if ok, err := builder.AppendRowsFast("default", table.Name, block); !ok || err != nil {
			b.Fatalf("append: %t %v", ok, err)
		}
	})
	if err := builder.Close(); err != nil {
		b.Fatal(err)
	}
	return dir
}

// Both database builders consume the same rows, reusing one batch of BLOBs.
func wideRowBatches(count int, consume func([][]any)) {
	rows := make([][]any, 1024)
	for i := range rows {
		rows[i] = []any{nil, make([]byte, 1024), i % 16, nil}
	}
	for start := 0; start < count; start += len(rows) {
		block := rows[:min(count-start, len(rows))]
		for i, row := range block {
			id := start + i
			row[0], row[3] = id, id/64
			binary.LittleEndian.PutUint64(row[1].([]byte), uint64(id))
		}
		consume(block)
	}
}
