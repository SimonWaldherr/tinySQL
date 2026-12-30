//go:build !amd64 && !arm64

package search

func packedCosineParts([]byte, []float64) (float64, float64, bool) { return 0, 0, false }

func packedCosineBatch([][]byte, []float64, []PackedCosineSums) bool { return false }

func packedL2Batch([][]byte, []float64, []float64) bool { return false }
