package search

import "math"

func VectorDot(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	return vectorDotKernel(a[:n], b[:n])
}

// VectorDotEqualLength uses the native kernel after the caller has established
// that a and b have the same length.
func VectorDotEqualLength(a, b []float64) float64 {
	return vectorDotKernel(a, b)
}

func VectorDotUnrolled(a, b []float64) float64 {
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+3 < len(a); i += 4 {
		s0 += a[i] * b[i]
		s1 += a[i+1] * b[i+1]
		s2 += a[i+2] * b[i+2]
		s3 += a[i+3] * b[i+3]
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < len(a); i++ {
		sum += a[i] * b[i]
	}
	return sum
}

func VectorL2Squared(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	return vectorL2SquaredKernel(a[:n], b[:n])
}

// VectorL2SquaredEqualLength uses the native kernel after the caller has
// established that a and b have the same length.
func VectorL2SquaredEqualLength(a, b []float64) float64 {
	return vectorL2SquaredKernel(a, b)
}

func VectorL2SquaredUnrolled(a, b []float64) float64 {
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+3 < len(a); i += 4 {
		d0 := a[i] - b[i]
		d1 := a[i+1] - b[i+1]
		d2 := a[i+2] - b[i+2]
		d3 := a[i+3] - b[i+3]
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < len(a); i++ {
		d := a[i] - b[i]
		sum += d * d
	}
	return sum
}

// VectorL1Distance computes the Manhattan (L1) distance, dispatching to a
// SIMD kernel where one exists (see vectorL1Kernel in the per-arch files) —
// mirroring how VectorDot/VectorL2Squared dispatch. Previously this metric
// had no SIMD path at all, unlike Dot and L2Squared.
func VectorL1Distance(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	return vectorL1Kernel(a[:n], b[:n])
}

func VectorL1Unrolled(a, b []float64) float64 {
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+3 < len(a); i += 4 {
		s0 += math.Abs(a[i] - b[i])
		s1 += math.Abs(a[i+1] - b[i+1])
		s2 += math.Abs(a[i+2] - b[i+2])
		s3 += math.Abs(a[i+3] - b[i+3])
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < len(a); i++ {
		sum += math.Abs(a[i] - b[i])
	}
	return sum
}

// VectorCosineParts computes dot(a,b), dot(a,a) and dot(b,b) in a single
// pass over both vectors, dispatching to a fused SIMD kernel where one
// exists. Cosine similarity needs all three quantities; when no cached norm
// is available (the scalar VEC_COSINE_SIMILARITY path), one fused pass costs
// the same memory traffic as a plain dot product instead of three separate
// loops.
func VectorCosineParts(a, b []float64) (dot, normA2, normB2 float64) {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	return vectorCosineKernel(a[:n], b[:n])
}

func VectorCosineUnrolled(a, b []float64) (dot, normA2, normB2 float64) {
	var d0, d1, n0, n1, m0, m1 float64
	i := 0
	for ; i+1 < len(a); i += 2 {
		a0, a1 := a[i], a[i+1]
		b0, b1 := b[i], b[i+1]
		d0 += a0 * b0
		d1 += a1 * b1
		n0 += a0 * a0
		n1 += a1 * a1
		m0 += b0 * b0
		m1 += b1 * b1
	}
	if i < len(a) {
		a0, b0 := a[i], b[i]
		d0 += a0 * b0
		n0 += a0 * a0
		m0 += b0 * b0
	}
	return d0 + d1, n0 + n1, m0 + m1
}

// VectorHammingDistance counts the positions where the (a[i] > 0) sign bit
// of a differs from that of b, clamped to the shorter of the two lengths.
//
// Unlike Dot/L2Squared/L1/Cosine above, this is a comparison-and-count
// reduction rather than an arithmetic multiply-accumulate or
// subtract-accumulate, so it doesn't fit the existing AVX2/SSE2/NEON kernel
// template those metrics share — a real SIMD kernel would need genuinely new
// instruction selection (packed compare + popcount-style reduction), not a
// mirror of an existing one. Given VEC_HAMMING_DISTANCE isn't confirmed to
// sit on any per-row hot path today, and given the same caution
// vector_math_arm64.go already applies to vectorL1Kernel — hand-derived SIMD
// bit patterns that can't be validated on real hardware risk silently
// corrupting results instead of failing to build — the deliberate choice
// here is to ship a portable scalar Go implementation on every architecture
// (amd64 included), leaving a real SIMD kernel as a future improvement.
func VectorHammingDistance(a, b []float64) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	// This compact loop consistently outperforms the manually unrolled variant
	// on current Go toolchains: the separate accumulators add dependency chains
	// without enabling a useful SIMD reduction for this comparison-heavy work.
	count := 0
	for i := 0; i < n; i++ {
		if (a[i] > 0) != (b[i] > 0) {
			count++
		}
	}
	return count
}

func VectorHammingUnrolled(a, b []float64) int {
	var c0, c1, c2, c3 int
	i := 0
	for ; i+3 < len(a); i += 4 {
		if (a[i] > 0) != (b[i] > 0) {
			c0++
		}
		if (a[i+1] > 0) != (b[i+1] > 0) {
			c1++
		}
		if (a[i+2] > 0) != (b[i+2] > 0) {
			c2++
		}
		if (a[i+3] > 0) != (b[i+3] > 0) {
			c3++
		}
	}
	count := c0 + c1 + c2 + c3
	for ; i < len(a); i++ {
		if (a[i] > 0) != (b[i] > 0) {
			count++
		}
	}
	return count
}

// VectorAccumulate adds src into dst elementwise, in place. It is used both by
// VEC_CENTROID and by IVF k-means training, so architecture-specific kernels
// can use vector loads, adds, and stores when that pays for their call cost.
// A short src falls back to the Go loop so it retains its normal bounds-check
// panic rather than reaching the assembly kernel with an invalid slice.
func VectorAccumulate(dst, src []float64) {
	if len(src) < len(dst) {
		VectorAccumulateUnrolled(dst, src)
		return
	}
	vectorAccumulateKernel(dst, src)
}

// VectorAccumulateUnrolled is the portable four-way implementation behind the
// architecture-specific VectorAccumulate dispatch.
func VectorAccumulateUnrolled(dst, src []float64) {
	i := 0
	for ; i+3 < len(dst); i += 4 {
		dst[i] += src[i]
		dst[i+1] += src[i+1]
		dst[i+2] += src[i+2]
		dst[i+3] += src[i+3]
	}
	for ; i < len(dst); i++ {
		dst[i] += src[i]
	}
}

func VectorDistance(metric string, a, b []float64, normA, normB float64) (float64, bool) {
	if len(a) != len(b) {
		return 0, false
	}
	switch metric {
	case "cosine":
		sim, ok := VectorCosineWithNorms(a, b, normA, normB)
		if !ok {
			return 0, false
		}
		return 1.0 - sim, true
	case "l2":
		return math.Sqrt(VectorL2Squared(a, b)), true
	case "manhattan":
		return VectorL1Distance(a, b), true
	case "dot":
		return -VectorDot(a, b), true
	default:
		return 0, false
	}
}

// VectorRankingDistance is VectorDistance for every purpose except deciding
// which rows rank best: for "l2" it skips the sqrt and returns the squared
// distance instead. Since sqrt is monotonic over non-negative reals, ranking
// by squared distance produces the identical ordering (and therefore
// identical top-k selection) as ranking by real distance — the real value is
// only needed once, on the small set of final results a query returns, not
// on every candidate a flat scan, IVF list, or HNSW graph traversal
// considers. Every other metric already avoids unnecessary sqrt calls
// (cosine needs none at all; manhattan/dot don't involve one), so this is
// identical to VectorDistance for them.
//
// Callers must run the result through VectorFinalizeDistance exactly once,
// at the point a value crosses from "internal ranking" to "exposed to the
// caller" (e.g. VEC_SEARCH's _vec_distance column) — see
// vecSearchTopKWithIndex, the single choke point every index mode's search
// funnels through, for where that happens today.
func VectorRankingDistance(metric string, a, b []float64, normA, normB float64) (float64, bool) {
	if metric == "l2" {
		if len(a) != len(b) {
			return 0, false
		}
		return VectorL2Squared(a, b), true
	}
	return VectorDistance(metric, a, b, normA, normB)
}

// VectorFinalizeDistance converts a VectorRankingDistance value back into the
// real distance VectorDistance would have returned for the same inputs.
func VectorFinalizeDistance(metric string, rankingDistance float64) float64 {
	if metric == "l2" {
		return math.Sqrt(rankingDistance)
	}
	return rankingDistance
}
