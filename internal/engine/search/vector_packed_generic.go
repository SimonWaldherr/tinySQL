//go:build !amd64 && !arm64

package search

// Leave the entire input to the scalar sizing and conversion loops.
func validatePackedBlocks([]byte) int         { return 0 }
func widenPackedBlocks([]float64, []byte) int { return 0 }
