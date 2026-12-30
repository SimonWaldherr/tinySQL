package search

import "math"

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
