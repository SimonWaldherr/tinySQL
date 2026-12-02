package engine

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Sparse overrides keep the fixture proportional to its selected vectors;
// corpus-sized graph allocations remain part of the measured operation.
func sparseFilteredANNFixture(rows, allowed, dims int) (*storage.Table, vecSearchColumnCacheEntry, *ragRowFilter) {
	table := storage.NewTable("sparse_filtered_ann", []storage.Column{{Name: "embedding", Type: storage.VectorType}}, false)
	cache := vecSearchColumnCacheEntry{table: table, rows: rows, normsReady: true, overrides: make(map[int]vecColumnOverride, allowed)}
	filter := &ragRowFilter{rows: make([]int, allowed)}
	for i := range filter.rows {
		row := i * (rows / allowed)
		filter.rows[i] = row
		vector := make([]float64, dims)
		for d := range vector {
			vector[d] = math.Sin(float64(i/2+1)*0.17 + float64(d)*0.2)
		}
		cache.overrides[row] = vecColumnOverride{vector: vector, norm: vectorL2Norm(vector), valid: true}
	}
	return table, cache, filter
}

func setUniformFilteredANNVectors(cache vecSearchColumnCacheEntry, filter *ragRowFilter) {
	random := rand.New(rand.NewPCG(11, 97))
	for _, row := range filter.rows {
		value := cache.overrides[row]
		for i := range value.vector {
			value.vector[i] = 2*random.Float64() - 1
		}
		value.norm = vectorL2Norm(value.vector)
		cache.overrides[row] = value
	}
}

func BenchmarkFilteredANNSelectiveBuild(b *testing.B) {
	for _, allowed := range []int{128, 1024, 4096} {
		b.Run(fmt.Sprint(allowed), func(b *testing.B) {
			table, cache, filter := sparseFilteredANNFixture(1000000, allowed, 16)
			b.ReportAllocs()
			for b.Loop() {
				idx, err := buildRAGFilteredANNIndex(b.Context(), table, "cosine", 16, cache, filter)
				if err != nil {
					b.Fatal(err)
				}
				runtime.KeepAlive(idx)
			}
		})
	}
}

func BenchmarkFilteredANNSelectiveSearch(b *testing.B) {
	table, cache, filter := sparseFilteredANNFixture(1000000, 4096, 16)
	// Exercise the usual contiguous-column resolver, not the map-based sparse
	// fixture used to isolate graph-build allocations above. Only selected
	// rows need payloads; corpus-sized headers are setup outside the timer.
	segment := vecColumnSegment{
		vectors: make([][]float64, cache.rowCount()),
		valid:   make([]bool, cache.rowCount()),
		norms:   make([]float64, cache.rowCount()),
	}
	for row, value := range cache.overrides {
		segment.vectors[row], segment.valid[row], segment.norms[row] = value.vector, value.valid, value.norm
	}
	cache.segments = []vecColumnSegment{segment}
	cache.overrides = nil
	idx, err := buildRAGFilteredANNIndex(b.Context(), table, "cosine", 16, cache, filter)
	if err != nil {
		b.Fatal(err)
	}
	query := make([]float64, 16)
	for d := range query {
		query[d] = math.Cos(float64(d) * 0.11)
	}
	norm := vectorL2Norm(query)
	b.ReportAllocs()
	for b.Loop() {
		rows, err := idx.searchFiltered(b.Context(), query, norm, 20, cache, filter)
		if err != nil || len(rows) != 20 {
			b.Fatalf("selection returned %d rows: %v", len(rows), err)
		}
	}
}

func BenchmarkFilteredANNGraphBuild(b *testing.B) {
	const allowed, dims = 4096, 32
	for _, workload := range []string{"Clustered", "Uniform"} {
		b.Run(workload, func(b *testing.B) {
			table, cache, filter := sparseFilteredANNFixture(8*allowed, allowed, dims)
			if workload == "Uniform" {
				setUniformFilteredANNVectors(cache, filter)
			}
			b.ReportAllocs()
			var idx *vecHNSWIndex
			for b.Loop() {
				var err error
				idx, err = buildRAGFilteredANNIndex(b.Context(), table, "cosine", dims, cache, filter)
				if err != nil {
					b.Fatal(err)
				}
			}
			links, allocated := 0, 0
			for _, layers := range idx.neighbors {
				for _, neighbors := range layers {
					links += len(neighbors)
					allocated += cap(neighbors)
				}
			}
			b.ReportMetric(float64(links), "edges")
			b.ReportMetric(float64(allocated), "edge_slots")
		})
	}
}

func BenchmarkFilteredANNSelectiveSQL(b *testing.B) {
	const tenant, name = "default", "bench_selective_ann"
	const dims = 64
	db := storage.NewDB()
	b.Cleanup(func() {
		purgeVectorCachesFor(tenant, name)
		_ = db.Close()
	})
	table := storage.NewTable(name, []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "scope", Type: storage.TextType},
		{Name: "embedding", Type: storage.VectorType},
	}, false)
	table.Rows = make([][]any, 8*vecSearchParallelMinRows)
	for id := range table.Rows {
		scope, distance := "blocked", 0.0
		if id%8 == 0 {
			scope, distance = "allowed", float64(id/8+1)
		}
		vector := make([]float64, dims)
		vector[0] = distance
		table.Rows[id] = []any{id, scope, vector}
	}
	if err := db.Put(tenant, table); err != nil {
		b.Fatal(err)
	}
	query := "[" + strings.Repeat("0,", dims-1) + "0]"
	stmt, err := NewParser(`SELECT id,_vec_distance FROM VEC_SEARCH_FILTERED('bench_selective_ann','embedding','` + query + `',10,
		'{"metric":"l2","index":"hnsw","pre_filter":{"equals":{"scope":"allowed"}}}')`).ParseStatement()
	if err != nil {
		b.Fatal(err)
	}
	execute := func(b *testing.B) {
		b.Helper()
		result, err := Execute(b.Context(), db, tenant, stmt)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 10 || result.Rows[0]["id"] != 0 || result.Rows[9]["id"] != 72 || result.Rows[0]["_vec_distance"] != float64(1) {
			b.Fatalf("unexpected filtered ANN results: %v", result.Rows)
		}
	}
	b.Run("ColdANN", func(b *testing.B) {
		execute(b) // Warm the row filter and SQL options before isolating the vector build.
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			purgeVectorCachesFor(tenant, name)
			b.StartTimer()
			execute(b)
		}
	})
	b.Run("WarmANN", func(b *testing.B) {
		execute(b)
		b.ReportAllocs()
		for b.Loop() {
			execute(b)
		}
	})
}
