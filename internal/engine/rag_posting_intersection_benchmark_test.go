package engine

import (
	"fmt"
	"testing"
)

// Measure scoring directly so repeated searches cannot bypass the intersection.
func BenchmarkRAGFilteredPostingGaps(b *testing.B) {
	cache, idf, allowed := ragPostingGapFixture(b)
	for _, term := range []string{"rare", "common"} {
		b.Run(term, func(b *testing.B) {
			node := ftsBindIDF(ftsParseQuery(term), idf, cache.termIDs)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := ftsDisjunctionTopK(b.Context(), cache, node, 24, allowed); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkRAGFilteredPostingSelectivity(b *testing.B) {
	db := ragBenchCorpus(b)
	b.Cleanup(func() { _ = db.Close() })
	table, _ := db.Get("default", "rag_chunks")
	cache := getFTSDocCache("default", table, []int{5})
	for _, stride := range []int{1, 4, 100, 10000} {
		b.Run(fmt.Sprintf("stride%d", stride), func(b *testing.B) {
			filter := &ragRowFilter{}
			for i := 0; i < len(table.Rows); i += stride {
				filter.rows = append(filter.rows, i)
			}
			for _, query := range []string{"term0", "term7 OR term23 OR term180 OR needle42"} {
				b.Run(query, func(b *testing.B) {
					key := ragFilteredFTSQueryCacheKey{table: table, version: table.Version, cols: "5", query: query, filter: filter}
					plan := ragPrepareFilteredFTSQuery("default", key, cache)
					b.ReportAllocs()
					for b.Loop() {
						if _, err := plan.topK(b.Context(), cache, 24); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
