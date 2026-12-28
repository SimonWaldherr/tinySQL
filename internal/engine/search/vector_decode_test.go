package search

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestDecodePackedVector(t *testing.T) {
	// Include unaligned inputs, partial blocks, negative zero and both
	// extremes of the finite float32 range.
	values := []uint32{0, 0x80000000, 1, 0x80000001, 0x7f7fffff, 0xff7fffff, 0x3f800000}
	for _, dims := range []int{1, 15, 16, 17, 31, 32, 63, 64, 385, 1536} {
		data := make([]byte, 4*dims+1)[1:]
		for i := range dims {
			binary.LittleEndian.PutUint32(data[4*i:], values[i%len(values)])
		}
		buf := make([]float64, dims+2)
		buf[0], buf[dims+1] = 123, 456
		dst := buf[1 : dims+1]
		if !DecodePackedVector(dst, data) {
			t.Fatalf("rejected finite %d-dimensional vector", dims)
		}
		for i, x := range dst {
			want := float64(math.Float32frombits(values[i%len(values)]))
			if math.Float64bits(x) != math.Float64bits(want) {
				t.Fatalf("dim %d element %d: got %g, want %g", dims, i, x, want)
			}
		}
		if buf[0] != 123 || buf[dims+1] != 456 {
			t.Fatalf("wrote past the output for %d dimensions", dims)
		}
		if DecodePackedVector(dst, data[:len(data)-1]) || DecodePackedVector(dst[:dims-1], data) {
			t.Fatal("accepted a partial value or shape mismatch")
		}
	}
}

func TestDecodePackedVectorNonFinite(t *testing.T) {
	const dims = 51
	dst := make([]float64, dims)
	data := make([]byte, 4*dims)
	if DecodePackedVector(nil, nil) {
		t.Fatal("accepted an empty vector")
	}
	for i := range dims {
		for _, bits := range []uint32{0x7f800000, 0xff800000, 0x7f800001, 0xffc00001} {
			binary.LittleEndian.PutUint32(data[4*i:], bits)
			if DecodePackedVector(dst, data) {
				t.Fatalf("accepted non-finite value %x at %d", bits, i)
			}
		}
		binary.LittleEndian.PutUint32(data[4*i:], 0)
	}
}
