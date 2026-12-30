package search

//go:noescape
func packedCosineNEON(data []byte, query []float64) (dot, norm2 float64)

func packedCosineParts(data []byte, query []float64) (dot, norm2 float64, ok bool) {
	if !vectorUseNEON {
		return 0, 0, false
	}
	dot, norm2 = packedCosineNEON(data, query)
	return dot, norm2, true
}
