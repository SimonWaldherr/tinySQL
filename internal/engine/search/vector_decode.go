package search

import (
	"encoding/binary"
	"math"
)

// DecodePackedVector widens a little-endian float32 embedding into a worker's
// scratch buffer. Malformed or non-finite input leaves dst unspecified.
func DecodePackedVector(dst []float64, data []byte) bool {
	if len(dst) == 0 || len(data)%4 != 0 || len(data)/4 != len(dst) {
		return false
	}
	if n := len(dst) &^ 15; n > 0 {
		consumed := decodePackedBlocks(dst[:n], data[:4*n])
		if consumed < 0 {
			return false
		}
		dst, data = dst[consumed:], data[4*consumed:]
	}
	for i := range dst {
		bits := binary.LittleEndian.Uint32(data[4*i:])
		if bits&0x7f800000 == 0x7f800000 {
			return false
		}
		dst[i] = float64(math.Float32frombits(bits))
	}
	return true
}
