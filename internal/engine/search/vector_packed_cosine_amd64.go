package search

// The caller supplies complete blocks of sixteen packed float32 coordinates.
// The squared norm also propagates any NaN or infinity in the packed row.
func packedCosineParts(data []byte, query []float64) (dot, norm2 float64, ok bool) {
	if vectorUseAVX2 {
		dot, norm2 = packedCosineAVX2(data, query)
	} else {
		dot, norm2 = packedCosineSSE2(data, query)
	}
	return dot, norm2, true
}

//go:noescape
func packedCosineSSE2(data []byte, query []float64) (dot, norm2 float64)

//go:noescape
func packedCosineAVX2(data []byte, query []float64) (dot, norm2 float64)

// Each row in the nonempty batch has the same width as the query. Dispatch
// once and use the same reduction tree as for a single embedding.
func packedCosineBatch(data [][]byte, query []float64, out []PackedCosineSums) bool {
	if vectorUseAVX2 {
		packedCosineBatchAVX2(data, query, out)
	} else {
		packedCosineBatchSSE2(data, query, out)
	}
	return true
}

//go:noescape
func packedCosineBatchSSE2(data [][]byte, query []float64, out []PackedCosineSums)

//go:noescape
func packedCosineBatchAVX2(data [][]byte, query []float64, out []PackedCosineSums)
