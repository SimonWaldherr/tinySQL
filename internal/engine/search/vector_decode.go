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

// ValidPackedVector checks a search BLOB before reserving space in a
// packed column. Invalid rows must not contribute to any segment offsets.
func ValidPackedVector(data []byte) bool {
	if len(data) == 0 || len(data)%4 != 0 || len(data)/4 > math.MaxInt/8 {
		return false
	}
	if n := len(data) &^ 63; n > 0 {
		consumed := validatePackedBlocks(data[:n])
		if consumed < 0 {
			return false
		}
		data = data[consumed:]
	}
	for len(data) != 0 {
		if binary.LittleEndian.Uint32(data)&0x7f800000 == 0x7f800000 {
			return false
		}
		data = data[4:]
	}
	return true
}

// WidenPackedVector converts exactly len(dst) little-endian float32 values.
// Column builds have already validated the BLOB in their sizing pass.
// The explicit VEC_FROM_BYTES codec also accepts infinities and NaNs.
func WidenPackedVector(dst []float64, data []byte) {
	if len(data)%4 != 0 || len(data)/4 != len(dst) {
		panic("packed vector length mismatch")
	}
	if n := len(dst) &^ 15; n > 0 {
		consumed := widenPackedBlocks(dst[:n], data[:4*n])
		dst, data = dst[consumed:], data[4*consumed:]
	}
	for i := range dst {
		dst[i] = float64(math.Float32frombits(binary.LittleEndian.Uint32(data[i*4:])))
	}
}
