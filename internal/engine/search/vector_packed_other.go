//go:build !amd64

package search

func hammingBlocks(a, b []float64) (int, int) { return 0, 0 }

// The output slice is zeroed by VectorBinaryQuantize.
func quantizeBlocks(dst, src []float64) int {
	i := 0
	for ; i+3 < len(src); i += 4 {
		if src[i] > 0 {
			dst[i] = 1
		}
		if src[i+1] > 0 {
			dst[i+1] = 1
		}
		if src[i+2] > 0 {
			dst[i+2] = 1
		}
		if src[i+3] > 0 {
			dst[i+3] = 1
		}
	}
	return i
}
