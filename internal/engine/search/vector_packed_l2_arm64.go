package search

//go:noescape
func packedL2BatchNEON(data [][]byte, query []float64, out []float64)

func packedL2Batch(data [][]byte, query []float64, out []float64) bool {
	if !vectorUseNEON {
		return false
	}
	packedL2BatchNEON(data, query, out)
	return true
}
