package engine

import (
	"fmt"
	"math"
	"testing"
)

func BenchmarkVecCosinePackedScan(b *testing.B) {
	const count, k = 8192, 20
	for _, dims := range []int{8, 96, 768} {
		b.Run(fmt.Sprint(dims), func(b *testing.B) {
			rows := make([][]any, count)
			query := make([]float64, dims)
			for d := range query {
				query[d] = math.Cos(float64(d) * 0.13)
			}
			for i := range rows {
				vector := make([]float64, dims)
				for d := range vector {
					vector[d] = math.Sin(float64(i)*0.07 + float64(d)*0.19)
				}
				rows[i] = []any{vector}
			}
			segments := appendVecColumnSegments(nil, rows, 0, true, 0)
			norm := vectorL2Norm(query)
			b.ReportAllocs()
			for b.Loop() {
				hits, err := scanVecCosineRange(b.Context(), segments, query, norm, 0, count, k)
				if err != nil || len(hits) != k {
					b.Fatalf("scan returned %d hits: %v", len(hits), err)
				}
			}
		})
	}
}
