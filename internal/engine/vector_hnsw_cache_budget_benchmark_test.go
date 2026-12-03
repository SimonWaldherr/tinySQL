package engine

import (
	"runtime"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkHNSWCacheBudget(b *testing.B) {
	const tenant, tableName = "default", "vec_docs"
	const rows, dims, k = 4096, 16, 8
	stmt := mustParse(`SELECT id, _vec_distance FROM VEC_SEARCH('vec_docs','embedding',
		'[0,0.07,0.13,0.2,0.27,0.33,0.4,0.47,0.53,0.6,0.67,0.73,0.8,0.87,0.93,1]',8,'l2','hnsw')`)
	run := func(b *testing.B, db *storage.DB) {
		result, err := Execute(b.Context(), db, tenant, stmt)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != k {
			b.Fatalf("got %d hits, want %d", len(result.Rows), k)
		}
	}

	b.Run("retention", func(b *testing.B) {
		databases := make([]*storage.DB, 8)
		tables := make([]*storage.Table, len(databases))
		b.Cleanup(func() {
			purgeVectorCachesFor(tenant, tableName)
			for _, db := range databases {
				if db != nil {
					_ = db.Close()
				}
			}
		})
		for i := range databases {
			databases[i] = makeVecSearchBenchmarkTable(rows, dims)
			var err error
			tables[i], err = databases[i].Get(tenant, tableName)
			if err != nil {
				b.Fatal(err)
			}
			run(b, databases[i])
		}
		warmColumns := func() {
			purgeVectorCachesFor(tenant, tableName)
			for _, table := range tables {
				getVecColumnCache(tenant, table, 1, false)
			}
		}
		warmColumns()
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			warmColumns()
			b.StartTimer()
			for _, db := range databases {
				run(b, db)
			}
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		vecHNSWCacheMu.RLock()
		indexes := len(vecHNSWCache)
		vecHNSWCacheMu.RUnlock()
		b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)), "retained-heap-B")
		b.ReportMetric(float64(indexes), "cached-graphs")
		runtime.KeepAlive(databases)
	})

	b.Run("warm", func(b *testing.B) {
		db := makeVecSearchBenchmarkTable(rows, dims)
		b.Cleanup(func() {
			purgeVectorCachesFor(tenant, tableName)
			_ = db.Close()
		})
		run(b, db)
		b.ReportAllocs()
		for b.Loop() {
			run(b, db)
		}
	})
}
