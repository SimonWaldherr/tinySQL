//go:build !arm64 && !amd64 && !386.sse2

package search

// Leave the whole input to the portable loop.
func decodePackedBlocks([]float64, []byte) int { return 0 }
