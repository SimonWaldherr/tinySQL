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
