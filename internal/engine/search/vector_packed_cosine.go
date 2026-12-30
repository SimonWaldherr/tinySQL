package search

import "math"

// PackedCosineSums holds the two reductions for one packed row. Norm2
// also signals invalid rows, since non-finite inputs propagate through it.
type PackedCosineSums struct {
	Dot, Norm2 float64
}

// PackedCosineBatch computes row sums for a single query without widening
// entire rows into temporary buffers. False leaves scoring to the caller's
// ordinary path, including partial blocks and CPUs without a batch kernel.
func PackedCosineBatch(data [][]byte, query []float64, out []PackedCosineSums) bool {
	if len(data) == 0 || len(out) < len(data) || len(query) == 0 || len(query)%16 != 0 || len(query) > math.MaxInt/4 {
		return false
	}
	width := 4 * len(query)
	for _, row := range data {
		if len(row) != width {
			return false
		}
	}
	return packedCosineBatch(data, query, out)
}

// PackedCosineDistance scores a little-endian float32 embedding directly.
// Each worker supplies its own scratch space for partial blocks, portable
// targets and queries requiring the scaled cosine fallback.
func PackedCosineDistance(data []byte, query []float64, queryNorm float64, scratch *[]float64) (float64, bool) {
	n := len(query)
	if n == 0 || len(data)%4 != 0 || len(data)/4 != n || queryNorm == 0 {
		return 0, false
	}
	if n%16 == 0 {
		if dot, norm2, ok := packedCosineParts(data, query); ok {
			// A nonzero finite float32 coordinate squared in float64
			// is normal. Even the longest possible row cannot overflow.
			// NaN and infinity propagate through the sum of squares.
			if !(norm2 > 0 && norm2 <= math.MaxFloat64) {
				return 0, false
			}
			denom := math.Sqrt(norm2) * queryNorm
			if queryNorm >= smallestNormalFloat64 && denom >= smallestNormalFloat64 && denom <= math.MaxFloat64 && math.Abs(dot) <= math.MaxFloat64 {
				return 1 - dot/denom, true
			}
		}
	}
	if len(*scratch) != n {
		*scratch = make([]float64, n)
	}
	v := *scratch
	if !DecodePackedVector(v, data) {
		return 0, false
	}
	similarity, ok := VectorCosineWithNormsEqualLength(v, query, VectorNorm(v), queryNorm)
	if !ok || math.IsNaN(similarity) {
		return 0, false
	}
	return 1 - similarity, true
}
