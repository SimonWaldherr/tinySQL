package engine

import "math/rand/v2"

// seedIVFCentroids samples one row from each disjoint part of the row set.
// Jitter breaks the fixed stride's alignment with periodically interleaved
// documents, while stratification still covers insertion-sorted collections.
// A private, fixed seed makes cold builds reproducible without global RNG state.
func seedIVFCentroids(rows ivfTrainingRows, nlist, dims int, cache vecSearchColumnCacheEntry) [][]float64 {
	centroids := make([][]float64, nlist)
	// validVectorRows has already selected a common dimension. Keep the
	// copied coordinates together, with each centroid owning a bounded slice.
	coordinates := make([]float64, nlist*dims)
	resolver := newVecRowResolver(&cache, false)
	rng := rand.New(rand.NewPCG(0, 1))
	width, remainder := rows.count/nlist, rows.count%nlist
	start := 0
	for i := range centroids {
		size := width
		if i < remainder {
			size++
		}
		row := rows.at(start + rng.IntN(size))
		if dims != 0 {
			end := (i + 1) * dims
			centroids[i] = coordinates[i*dims : end : end]
			// Packed rows decode directly into the destination. Other
			// layouts return borrowed coordinates that need copying.
			vector, _, _ := resolver.transient(row, dims, &centroids[i])
			copy(centroids[i], vector)
		}
		start += size
	}
	return centroids
}
