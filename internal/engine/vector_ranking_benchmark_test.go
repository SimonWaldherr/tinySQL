package engine

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"
)

// Rotate through different heaps so the branch predictor does not learn
// a single repeated sequence of candidate comparisons.
func BenchmarkVectorRanking(b *testing.B) {
	for _, size := range []int{10, 20, 40, 64, 100, 256, 1024, 8192} {
		rng := rand.New(rand.NewSource(42))
		var inputs [64]vecScoredHeap
		for i := range inputs {
			h := make(vecScoredHeap, 0, size)
			for row := range size {
				vecScoredHeapPush(&h, vecScoredRow{rowIdx: row, distance: rng.Float64()})
			}
			inputs[i] = h
		}
		run := func(b *testing.B, limit int) {
			buffer := make(vecScoredHeap, size)
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				copy(buffer, inputs[i])
				i = (i + 1) % len(inputs)
				h := buffer
				if limit == 0 {
					runtime.KeepAlive(topKFromHeap(&h, size))
				} else {
					runtime.KeepAlive(rankHNSWResults(h, limit))
				}
			}
		}
		b.Run(fmt.Sprintf("rows%d", size), func(b *testing.B) { run(b, 0) })
		if size == vecHNSWEfSearchMin || size == vecHNSWEfConstruction || size == 256 {
			b.Run(fmt.Sprintf("hnsw%d", size), func(b *testing.B) { run(b, size) })
			if size == vecHNSWEfSearchMin {
				b.Run("hnsw40_top10", func(b *testing.B) { run(b, 10) })
				b.Run("hnsw40_top20", func(b *testing.B) { run(b, 20) })
			}
		}
	}
}

// Include scanning, worker-local ranking and the final merge. A limit just
// below the corpus size exercises selection as well as result ordering.
func BenchmarkVectorWideTopK(b *testing.B) {
	const count = 65536
	table, queries := hnswRecallCorpus(count, 8, 1)
	cache := buildVecColumnCache(table, 1, false)
	for _, k := range []int{20, count * 3 / 4, count - 1, count} {
		b.Run(fmt.Sprintf("k%d", k), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				hits, err := vecSearchFlat(b.Context(), table.Rows, "l2", queries[0], 0, k, cache)
				if err != nil || len(hits) != k {
					b.Fatalf("got %d hits, err = %v", len(hits), err)
				}
			}
		})
	}
}
