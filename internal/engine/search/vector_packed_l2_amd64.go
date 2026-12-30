package search

//go:noescape
func packedL2BatchAVX2(data [][]byte, query []float64, out []float64)

//go:noescape
func packedL2BatchSSE2(data [][]byte, query []float64, out []float64)

func packedL2Batch(data [][]byte, query []float64, out []float64) bool {
	if vectorUseAVX2 {
		packedL2BatchAVX2(data, query, out)
	} else {
		packedL2BatchSSE2(data, query, out)
	}
	return true
}
