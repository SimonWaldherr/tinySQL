//go:build 386 && 386.sse2

package search

const VectorMathBackend = "386-sse2"

func vectorDotKernel(a, b []float64) float64 {
	return vectorDotSSE2(a, b)
}

func vectorL2SquaredKernel(a, b []float64) float64 {
	return vectorL2SquaredSSE2(a, b)
}

func vectorL1Kernel(a, b []float64) float64 {
	return vectorL1SSE2(a, b)
}

func vectorCosineKernel(a, b []float64) (dot, normA2, normB2 float64) {
	return VectorCosineUnrolled(a, b)
}
