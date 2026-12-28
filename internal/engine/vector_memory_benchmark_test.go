package engine

import "testing"

// Include admission and the first search. Purge between iterations so that
// the second request cannot hide the cost of copying a cold column.
func BenchmarkVectorColdColumn(b *testing.B) {
	benchmarkVectorColumn(b, true)
}

func BenchmarkVectorWarmColumn(b *testing.B) {
	benchmarkVectorColumn(b, false)
}

func benchmarkVectorColumn(b *testing.B, cold bool) {
	const tenant = "column-admission"
	const dims = 384
	table, queries := packedANNCorpus(8192, dims, 1)
	query := queries[0]
	norm := vectorL2Norm(query)
	defer purgeVectorCachesFor(tenant, table.Name)
	if !cold {
		vecColumnForSearch(tenant, table, 1, dims, true)
	}
	b.ReportAllocs()
	for b.Loop() {
		column := vecColumnForSearch(tenant, table, 1, dims, true)
		hits, err := vecSearchFlat(b.Context(), table.Rows, "cosine", query, norm, 10, column)
		if err != nil || len(hits) != 10 {
			b.Fatalf("got %d hits: %v", len(hits), err)
		}
		if cold {
			purgeVectorCachesFor(tenant, table.Name)
		}
	}
}
