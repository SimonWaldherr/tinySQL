package engine

import (
	"fmt"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Distribute rows across the whole layer, independent of insertion order.
func BenchmarkSpatialPointGrid(b *testing.B) {
	const n = 1 << 18
	table := storage.NewTable("sites", []storage.Column{{Name: "geom", Type: storage.GeometryType}}, false)
	table.Rows = make([][]any, n)
	for i := range table.Rows {
		id := i * 65537 & (n - 1)
		table.Rows[i] = []any{fmt.Sprintf(`{"type":"Point","coordinates":[%d,%d]}`, id%512-256, id/512-256)}
	}
	build := func(b *testing.B) *geoGridIndex {
		idx, err := buildGeoGridIndex(b.Context(), table, 0)
		if err != nil || idx.validCount != n {
			b.Fatalf("incomplete grid: %v", err)
		}
		return idx
	}
	b.Run("build", func(b *testing.B) {
		b.ReportAllocs()
		var idx *geoGridIndex
		for b.Loop() {
			idx = build(b)
		}
		b.ReportMetric(float64(idx.estimatedBytes(geoIndexCacheKey{table: table.Name})), "cache-B")
	})
	idx := build(b)
	for _, radius := range []float64{2, 128} {
		b.Run(fmt.Sprintf("radius-%g", radius), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				geoCandidateBenchmarkSink = idx.candidatesBBox(-radius, -radius, radius, radius)
			}
		})
	}
	// A gap between distant clusters should be cheap to reject.
	for i := range table.Rows {
		table.Rows[i] = table.Rows[i%2*(n-1)]
	}
	b.Run("sparse-gap", func(b *testing.B) {
		sparse := build(b)
		b.ReportAllocs()
		for b.Loop() {
			if len(sparse.candidatesBBox(-128, -128, 128, 128)) != 0 {
				b.Fatal("unexpected candidate")
			}
		}
	})
}
