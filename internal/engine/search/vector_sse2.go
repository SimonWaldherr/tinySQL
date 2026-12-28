//go:build amd64 || (386 && 386.sse2)

package search

//go:noescape
func vectorDotSSE2(a, b []float64) float64

//go:noescape
func vectorL2SquaredSSE2(a, b []float64) float64

//go:noescape
func vectorL1SSE2(a, b []float64) float64

//go:noescape
func decodePackedSSE2(dst []float64, data []byte) uint32

//go:noescape
func vectorAccumulateSSE2(dst, src []float64)

// DecodePackedVector supplies complete blocks of sixteen float32 values.
// The kernel returns a nonzero mask if any exponent has all bits set.
func decodePackedBlocks(dst []float64, data []byte) int {
	if decodePackedSSE2(dst, data) != 0 {
		return -1
	}
	return len(dst)
}

func vectorAccumulateKernel(dst, src []float64) {
	// Each packed store follows its two loads immediately. Only a one-cell
	// forward overlap can change the next source inside the same pair.
	if len(dst) < 16 || &dst[0] == &src[1] {
		VectorAccumulateUnrolled(dst, src)
		return
	}
	n := len(dst) &^ 7
	vectorAccumulateSSE2(dst[:n], src[:n])
	for i := n; i < len(dst); i++ {
		dst[i] += src[i]
	}
}
