package engine

import "testing"

func BenchmarkIVFLabelScan(b *testing.B) {
	const count, dims = 131075, 64
	for _, layout := range []string{"dense", "gaps"} {
		b.Run(layout, func(b *testing.B) {
			table, queries := packedANNCorpus(count, dims, 8)
			if layout == "gaps" {
				for i := 1; i < count; i += 19 {
					table.Rows[i][1] = nil
				}
			}
			cache := directVecColumn(table, 1, count)
			idx, err := buildVecIVFIndex(b.Context(), table, "cosine", dims, cache)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				query := queries[i%len(queries)]
				hits, err := idx.search(b.Context(), query, vectorL2Norm(query), 10, cache)
				if err != nil || len(hits) != 10 {
					b.Fatalf("hits=%d err=%v", len(hits), err)
				}
				i++
			}
			b.ReportMetric(float64(vecIVFIndexBytes(vecIndexCacheKey{}, idx)), "index-B")
		})
	}
}
