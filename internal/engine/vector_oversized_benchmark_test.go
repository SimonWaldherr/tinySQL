package engine

import (
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// The coordinates and per-row metadata together exceed the default 256 MiB.
// Use -benchtime=1x for the first lookup, or a larger count for repeated scans.
func BenchmarkVecOversizedFlat(b *testing.B) {
	if testing.Short() {
		b.Skip("allocates a million source vectors")
	}
	const rows, dims = 1_000_000, 32
	isolateVecColumnCacheForBudgetTest(b, 256<<20)
	table := storage.NewTable("large_vectors", []storage.Column{{Name: "embedding", Type: storage.VectorType}}, false)
	data := make([]float64, rows*dims)
	table.Rows = make([][]any, rows)
	for i := range table.Rows {
		v := data[i*dims : (i+1)*dims : (i+1)*dims]
		for j := range v {
			v[j] = float64((i+j*7)%127 - 63)
		}
		v[0] = float64(i+1) / rows
		table.Rows[i] = []any{v}
	}
	search := oversizedBenchmarkSearch(b, table, vecIndexFlat)
	i := 0
	b.ReportAllocs()
	for b.Loop() {
		i = (i + 7919) % rows
		if got := search(table.Rows[i][0].([]float64)); got != i {
			b.Fatalf("nearest row = %d, want %d", got, i)
		}
	}
}

// Force the same budget pressure on a smaller corpus to keep index build
// time out of the way when measuring warm, changing ANN queries.
func BenchmarkVecOversizedANN(b *testing.B) {
	table, queries := hnswRecallCorpus(8192, 96, 64)
	benchmarkOversizedANN(b, table, queries)
}

func BenchmarkVecOversizedPackedANN(b *testing.B) {
	table, queries := packedANNCorpus(8192, 96, 64)
	benchmarkOversizedANN(b, table, queries)
}

func benchmarkOversizedANN(b *testing.B, table *storage.Table, queries [][]float64) {
	for _, mode := range []string{vecIndexHNSW, vecIndexIVF} {
		b.Run(mode, func(b *testing.B) {
			isolateVecColumnCacheForBudgetTest(b, 1<<20)
			search := oversizedBenchmarkSearch(b, table, mode)
			search(queries[0])
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				i = (i + 1) % len(queries)
				search(queries[i])
			}
		})
	}
}

func oversizedBenchmarkSearch(b *testing.B, table *storage.Table, mode string) func([]float64) int {
	const tenant = "default"
	if vecQueryCacheEnabled() {
		b.Fatal("disable vector result caching to measure ranking")
	}
	db := storage.NewDB()
	b.Cleanup(func() {
		purgeVectorCachesFor(tenant, table.Name)
		_ = db.Close()
	})
	if err := db.Put(tenant, table); err != nil {
		b.Fatal(err)
	}
	env := ExecEnv{ctx: b.Context(), tenant: tenant, db: db}
	args := vecSearchArgs{tableName: table.Name, colName: "embedding", metric: "cosine", indexMode: mode, k: 10}
	return func(query []float64) int {
		args.queryVec = query
		_, hits, err := vecSearchCandidates(env.ctx, env, args)
		if err != nil || len(hits) != args.k {
			b.Fatalf("got %d hits, err = %v", len(hits), err)
		}
		return hits[0].rowIdx
	}
}

func BenchmarkVecOversizedHNSWBuild(b *testing.B) {
	isolateVecColumnCacheForBudgetTest(b, 1<<20)
	table, queries := hnswRecallCorpus(4096, 384, 1)
	search := oversizedBenchmarkSearch(b, table, vecIndexHNSW)
	b.ReportAllocs()
	for b.Loop() {
		purgeVectorCachesFor("default", table.Name)
		table.VectorIndexes = nil // force construction instead of hydration
		search(queries[0])
	}
}
