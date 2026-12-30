package benchmarks

import (
	"os"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// BenchmarkPagedIOProfiles compares pager requests on one immutable artifact.
// The OS can cache the file. ReadCalls counts ReadAt attempts, including
// read-ahead, and PageReads measures how many pages those requests cover.
func BenchmarkPagedIOProfiles(b *testing.B) {
	count := 32 << 10
	if os.Getenv("TINYSQL_BENCH_MILLION") == "1" {
		count = 1_000_000
	}
	dir := buildWideRows(b, count)
	// Visit one row per block in a reproducible permutation. Even
	// the sparse working set exceeds the pager cache on repeated iterations.
	var ids [512]int64
	for i := range ids {
		ids[i] = int64((i*73)%len(ids)*(count/len(ids)) + 13)
	}
	var nearby [1024]int64
	for i := range nearby {
		nearby[i] = int64(count/2 + i*2)
	}
	for _, profile := range []storage.IOProfile{
		storage.IOProfileAuto, storage.IOProfileDefault, storage.IOProfileHDD, storage.IOProfileSSD,
		storage.IOProfileNVMe, storage.IOProfileNetwork,
	} {
		name := string(profile)
		if profile == storage.IOProfileAuto {
			name = "auto"
		}
		cfg := storage.StorageConfig{
			Path: dir, Mode: storage.ModePagedIndex, ReadOnly: true,
			MaxMemoryBytes: 4 << 20, IOProfile: profile,
		}
		b.Run("scan/"+name, func(b *testing.B) { measurePagedReads(b, cfg, count, count, nil) })
		// Stopping after a few leaves exposes the cost of speculative reads.
		b.Run("prefix/"+name, func(b *testing.B) { measurePagedReads(b, cfg, count, 32, nil) })
		b.Run("nearby/"+name, func(b *testing.B) { measurePagedReads(b, cfg, count, len(nearby), nearby[:]) })
		b.Run("sparse/"+name, func(b *testing.B) { measurePagedReads(b, cfg, count, len(ids), ids[:]) })
	}
}

func measurePagedReads(b *testing.B, cfg storage.StorageConfig, count, rows int, ids []int64) {
	db, err := storage.OpenDB(cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	reader := db.Backend().(*storage.PagedIndexBackend)
	if n, err := reader.TableRowCount("default", "features"); err != nil || n != int64(count) {
		b.Fatalf("catalog count=%d, error=%v", n, err)
	}
	stopEarly := ids == nil && rows < count
	columns := []bool{true, false, false, true}
	seen := 0
	visit := func(id int, row []any) (bool, error) {
		if seen >= rows {
			b.Fatalf("unexpected extra row %d", id)
		}
		want := seen
		if ids != nil {
			want = int(ids[seen])
		}
		if id != want || row[0] != float64(want) || row[1] != nil || row[2] != nil || row[3] != float64(want/64) {
			b.Fatalf("position %d: unexpected projection for ID %d, want %d", seen, id, want)
		}
		seen++
		return !stopEarly || seen < rows, nil
	}
	ctx := b.Context()
	before := db.BackendStats()
	b.ReportAllocs()
	cpu := benchmarkCPUTime()
	for b.Loop() {
		seen = 0
		if ids == nil {
			err = reader.ScanProjectedRows(ctx, "default", "features", columns, visit)
		} else {
			err = reader.VisitProjectedRows(ctx, "default", "features", ids, columns, visit)
		}
		if err != nil || seen != rows {
			b.Fatalf("visited %d of %d rows, error=%v", seen, rows, err)
		}
	}
	reportRetrievalCPU(b, cpu)
	b.ReportMetric(float64(rows), "rows/op")
	after := db.BackendStats()
	if after.LoadCount != 0 || after.PinnedPages != 0 {
		b.Fatalf("unexpected table load or pin: %+v", after)
	}
	b.ReportMetric(float64(after.ReadCalls-before.ReadCalls)/float64(b.N), "readat/op")
	b.ReportMetric(float64(after.PageReads-before.PageReads)/float64(b.N), "pages/op")
}
