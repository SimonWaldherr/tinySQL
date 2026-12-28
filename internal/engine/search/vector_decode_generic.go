//go:build !arm64

package search

// Leave the whole input to the portable loop.
func decodePackedBlocks([]float64, []byte) int { return 0 }
