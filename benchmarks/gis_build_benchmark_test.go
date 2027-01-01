package benchmarks

import (
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Run one case per process with -benchtime=1x. Peak RSS includes the
// runtime, the input batch, index maintenance and the final close.
func BenchmarkGISArtifactBuild(b *testing.B) {
	for _, order := range []string{"plain", "ordered", "shuffled"} {
		for _, engine := range []string{"tinysql", "sqlite"} {
			b.Run(order+"/"+engine, func(b *testing.B) {
				if b.N != 1 {
					b.Skip("run with -benchtime=1x")
				}
				path := filepath.Join(b.TempDir(), "points")
				const batch = 1000
				values := make([]any, 4*batch)
				rows := make([][]any, batch)
				for i := range rows {
					rows[i] = values[4*i : 4*i+4 : 4*i+4]
				}
				b.ReportAllocs()
				b.ResetTimer()
				appendRows, closeDB := gisDestination(b, engine, path, order != "plain")
				for start := 0; start < rssRows; start += batch {
					for j, row := range rows {
						id := start + j
						if order == "shuffled" {
							// Each strip arrives in a different order from its index.
							id = start + j*73%batch
						}
						row[0], row[1], row[2], row[3] = int64(14), int64(id/1000), int64(id%1000), int64(id)
					}
					appendRows(rows, values)
				}
				closeDB()
				b.StopTimer()
				if peak := benchmarkPeakRSSBytes(); peak > 0 {
					b.ReportMetric(float64(peak)/(1<<20), "peak-MiB")
				}
				dsn := "file:" + path + "?mode=ro&immutable=1"
				if engine == "tinysql" {
					dsn = "file:" + path + "?mode=paged_index&read_only=1&max_memory_bytes=4MiB"
				}
				db := openParity(b, engine, dsn)
				var count int
				checkRSS(b, db.QueryRow("SELECT COUNT(*) FROM points").Scan(&count))
				if count != rssRows {
					b.Fatalf("count=%d", count)
				}
				if order != "plain" {
					for _, id := range []int{0, 999, 1000, 471123, rssRows - 1} {
						var got int
						checkRSS(b, db.QueryRow("SELECT id FROM points WHERE z=? AND x=? AND y=?", 14, id/1000, id%1000).Scan(&got))
						if got != id {
							b.Fatalf("got %d, want %d", got, id)
						}
					}
				}
			})
		}
	}
}

// Both destinations are private files until close. SQLite uses one
// transaction and a prepared multi-row insert to amortize driver calls.
func gisDestination(b *testing.B, engine, path string, indexed bool) (func([][]any, []any), func()) {
	if engine == "tinysql" {
		db, err := storage.OpenPagedArtifactBuilder(path, 8<<20, 0)
		checkRSS(b, err)
		b.Cleanup(func() { _ = db.Close() })
		t := storage.NewTable("points", []storage.Column{
			{Name: "z", Type: storage.IntType}, {Name: "x", Type: storage.IntType},
			{Name: "y", Type: storage.IntType}, {Name: "id", Type: storage.IntType},
		}, false)
		if indexed {
			checkRSS(b, t.CreateSecondaryIndex("coords", []string{"z", "x", "y"}, true))
		}
		checkRSS(b, db.Backend().SaveTable("default", t))
		return func(rows [][]any, _ []any) {
			ok, err := db.AppendRowsFast("default", "points", rows)
			if !ok || err != nil {
				b.Fatalf("append: %t, %v", ok, err)
			}
		}, func() { checkRSS(b, db.Close()) }
	}
	db := openParity(b, "sqlite", path)
	mustExec(b, db, "PRAGMA page_size=8192; PRAGMA cache_size=-6144; PRAGMA journal_mode=OFF; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON")
	tx, err := db.Begin()
	checkRSS(b, err)
	b.Cleanup(func() { _ = tx.Rollback() })
	_, err = tx.Exec("CREATE TABLE points (z INT, x INT, y INT, id INT)")
	checkRSS(b, err)
	if indexed {
		_, err = tx.Exec("CREATE UNIQUE INDEX coords ON points(z,x,y)")
		checkRSS(b, err)
	}
	const group = 100
	stmt, err := tx.Prepare("INSERT INTO points VALUES " + strings.Repeat("(?,?,?,?),", group-1) + "(?,?,?,?)")
	checkRSS(b, err)
	return func(_ [][]any, values []any) {
			for len(values) > 0 {
				if _, err := stmt.Exec(values[:4*group]...); err != nil {
					b.Fatal(err)
				}
				values = values[4*group:]
			}
		}, func() {
			checkRSS(b, stmt.Close())
			checkRSS(b, tx.Commit())
			checkRSS(b, db.Close())
		}
}

// BenchmarkGISResidentIndex isolates SQL CREATE INDEX from loading the rows.
// Peak RSS still includes the table, statement execution and Go runtime.
func BenchmarkGISResidentIndex(b *testing.B) { benchmarkGISResidentIndex(b, false) }

// Shift alternate strips by their width to leave half the grid empty.
func BenchmarkGISResidentSparseIndex(b *testing.B) { benchmarkGISResidentIndex(b, true) }

func benchmarkGISResidentIndex(b *testing.B, sparse bool) {
	y := func(id int) int {
		if sparse && id/1000%2 != 0 {
			return id%1000 + 1000
		}
		return id % 1000
	}

	for _, e := range []struct{ name, dsn string }{
		{"tinysql", "mem://?tenant=default"}, {"sqlite", ":memory:"},
	} {
		b.Run(e.name, func(b *testing.B) {
			if b.N != 1 {
				b.Skip("run with -benchtime=1x")
			}
			db := openParity(b, e.name, e.dsn)
			mustExec(b, db, "CREATE TABLE points (z INT, x INT, y INT, id INT)")
			loadStart := time.Now()
			tx, err := db.Begin()
			checkRSS(b, err)
			defer tx.Rollback()
			stmt, err := tx.Prepare("INSERT INTO points VALUES (14,?,?,?)")
			checkRSS(b, err)
			for i := range rssRows {
				id := i * 73 % rssRows
				if _, err := stmt.Exec(id/1000, y(id), id); err != nil {
					b.Fatal(err)
				}
			}
			checkRSS(b, stmt.Close())
			checkRSS(b, tx.Commit())
			loadTime := time.Since(loadStart)
			loadPeak := benchmarkPeakRSSBytes()
			b.ReportAllocs()
			b.ResetTimer()
			mustExec(b, db, "CREATE UNIQUE INDEX coords ON points(z,x,y)")
			b.StopTimer()
			b.ReportMetric(float64(loadTime)/float64(time.Millisecond), "load-ms")
			if loadPeak > 0 {
				b.ReportMetric(float64(loadPeak)/(1<<20), "load-MiB")
			}
			if peak := benchmarkPeakRSSBytes(); peak > 0 {
				b.ReportMetric(float64(peak)/(1<<20), "peak-MiB")
			}
			// Sample only after recording time and peak RSS. The live Go
			// heap excludes native allocations made by SQLite.
			runtime.GC()
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			b.ReportMetric(float64(stats.HeapAlloc)/(1<<20), "live-Go-MiB")
			var got int
			checkRSS(b, db.QueryRow("SELECT id FROM points WHERE z=14 AND x=771 AND y=?", y(771301)).Scan(&got))
			if got != 771301 {
				b.Fatalf("got id %d", got)
			}
		})
	}
}
