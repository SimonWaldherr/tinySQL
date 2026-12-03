package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkFilteredANNRetentionPressure(b *testing.B) {
	const tenant, name = "default", "bench_ann_retention"
	const scopes, dims = 8, 64
	db := storage.NewDB()
	b.Cleanup(func() {
		purgeVectorCachesFor(tenant, name)
		purgeRAGPreFilterCachesFor(name)
		_ = db.Close()
	})
	table := storage.NewTable(name, []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "scope", Type: storage.IntType},
		{Name: "embedding", Type: storage.VectorType},
	}, false)
	table.Rows = make([][]any, scopes*vecSearchParallelMinRows)
	for id := range table.Rows {
		vector := make([]float64, dims)
		vector[0] = float64(id/scopes + 1)
		table.Rows[id] = []any{id, id % scopes, vector}
	}
	if err := db.Put(tenant, table); err != nil {
		b.Fatal(err)
	}
	query := "[" + strings.Repeat("0,", dims-1) + "0]"
	var statements [scopes]Statement
	for scope := range statements {
		stmt, err := NewParser(fmt.Sprintf(`SELECT id,_vec_distance FROM VEC_SEARCH_FILTERED('%s','embedding','%s',6,
			'{"metric":"l2","index":"hnsw","pre_filter":{"equals":{"scope":%d}}}')`, name, query, scope)).ParseStatement()
		if err != nil {
			b.Fatal(err)
		}
		statements[scope] = stmt
	}
	search := func(b *testing.B, scope int) {
		b.Helper()
		result, err := Execute(b.Context(), db, tenant, statements[scope])
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 6 || result.Rows[0]["id"] != scope || result.Rows[5]["id"] != scope+5*scopes ||
			result.Rows[0]["_vec_distance"] != float64(1) {
			b.Fatalf("unexpected results for scope %d: %v", scope, result.Rows)
		}
	}
	for scope := range statements {
		search(b, scope)
	}
	b.Run("ColdBatch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			purgeRAGFilteredANNCachesFor(tenant, name)
			b.StartTimer()
			for scope := range statements {
				search(b, scope)
			}
		}
		graphs, packed := 0, 0
		ragFilteredANNCache.RLock()
		for key, entry := range ragFilteredANNCache.entries {
			idx := entry.idx
			if key.table == table && idx.filteredCache != nil {
				graphs++
				for _, segment := range idx.filteredCache.segments {
					packed += cap(segment.data) * 8
				}
			}
		}
		ragFilteredANNCache.RUnlock()
		b.ReportMetric(float64(graphs), "retained_graphs")
		b.ReportMetric(float64(packed), "retained_packed_B")
	})
	b.Run("WarmANN", func(b *testing.B) {
		search(b, 0)
		b.ReportAllocs()
		for b.Loop() {
			search(b, 0)
		}
	})
}
