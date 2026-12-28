package search

// All three conversion paths receive nonempty blocks of 16 coordinates.
// Validation returns a nonzero mask for an all-ones exponent in any lane.

//go:noescape
func validatePackedSSE2(data []byte) uint32

//go:noescape
func validatePackedAVX2(data []byte) uint32

//go:noescape
func widenPackedSSE2(dst []float64, data []byte)

//go:noescape
func widenPackedAVX2(dst []float64, data []byte)

//go:noescape
func decodePackedAVX2(dst []float64, data []byte) uint32

func validatePackedBlocks(data []byte) int {
	var mask uint32
	if vectorUseAVX2 {
		mask = validatePackedAVX2(data)
	} else {
		mask = validatePackedSSE2(data)
	}
	if mask != 0 {
		return -1
	}
	return len(data)
}

func widenPackedBlocks(dst []float64, data []byte) int {
	if vectorUseAVX2 {
		widenPackedAVX2(dst, data)
	} else {
		widenPackedSSE2(dst, data)
	}
	return len(dst)
}

func decodePackedBlocks(dst []float64, data []byte) int {
	var mask uint32
	if vectorUseAVX2 {
		mask = decodePackedAVX2(dst, data)
	} else {
		mask = decodePackedSSE2(dst, data)
	}
	if mask != 0 {
		return -1
	}
	return len(dst)
}

//go:noescape
func quantizeSSE2(dst, src []float64)

//go:noescape
func quantizeAVX2(dst, src []float64)

//go:noescape
func hammingSSE2(a, b []float64) int

//go:noescape
func hammingAVX2(a, b []float64) int

func quantizeBlocks(dst, src []float64) int {
	n := len(src) &^ 7
	if n < 16 {
		return 0
	}
	if vectorUseAVX2 {
		quantizeAVX2(dst[:n], src[:n])
	} else {
		quantizeSSE2(dst[:n], src[:n])
	}
	return n
}

func hammingBlocks(a, b []float64) (int, int) {
	n := len(a) &^ 7
	if n < 16 {
		return 0, 0
	}
	if vectorUseAVX2 {
		return n, hammingAVX2(a[:n], b[:n])
	}
	return n, hammingSSE2(a[:n], b[:n])
}
