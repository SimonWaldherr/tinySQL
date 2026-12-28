package search

import (
	"encoding/binary"
	"math"
	"strconv"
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
		if !ValidPackedVector(data) || !DecodePackedVector(dst, data) {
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
		if ValidPackedVector(data[:len(data)-1]) || DecodePackedVector(dst, data[:len(data)-1]) || DecodePackedVector(dst[:dims-1], data) {
			t.Fatal("accepted a partial value or shape mismatch")
		}
	}
}

func TestDecodePackedVectorNonFinite(t *testing.T) {
	const dims = 51
	dst := make([]float64, dims)
	data := make([]byte, 4*dims)
	if ValidPackedVector(nil) || DecodePackedVector(nil, nil) {
		t.Fatal("accepted an empty vector")
	}
	for i := range dims {
		for _, bits := range []uint32{0x7f800000, 0xff800000, 0x7f800001, 0xffc00001} {
			binary.LittleEndian.PutUint32(data[4*i:], bits)
			if ValidPackedVector(data) || DecodePackedVector(dst, data) {
				t.Fatalf("accepted non-finite value %x at %d", bits, i)
			}
		}
		binary.LittleEndian.PutUint32(data[4*i:], 0)
	}
}

func BenchmarkDecodePackedVector(b *testing.B) {
	for _, dims := range []int{16, 96, 385, 768, 1536} {
		b.Run(strconv.Itoa(dims), func(b *testing.B) {
			data := make([]byte, dims*4)
			for i := range dims {
				binary.LittleEndian.PutUint32(data[i*4:], math.Float32bits(float32(math.Sin(float64(i)))))
			}
			dst := make([]float64, dims)
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				if !DecodePackedVector(dst, data) {
					b.Fatal("finite embedding rejected")
				}
			}
		})
	}
}

func TestWidenPackedVector(t *testing.T) {
	// Unaligned input, guard values and IEEE special values, including
	// NaN payloads that the explicit binary codec must preserve.
	values := []uint32{0, 0x80000000, 1, 0x80000001, 0x7f7fffff, 0xff7fffff, 0x7f800000, 0xff800000, 0x7f800001, 0xffc00042}
	for n := 0; n <= 80; n++ {
		data := make([]byte, n*4+1)[1:]
		for i := range n {
			binary.LittleEndian.PutUint32(data[i*4:], values[i%len(values)])
		}
		buf := make([]float64, n+2)
		buf[0], buf[n+1] = 1, 2
		WidenPackedVector(buf[1:n+1], data)
		for i, x := range buf[1 : n+1] {
			want := float64(math.Float32frombits(values[i%len(values)]))
			if math.Float64bits(x) != math.Float64bits(want) {
				t.Fatalf("n=%d, lane=%d: bits %x, want %x", n, i, math.Float64bits(x), math.Float64bits(want))
			}
		}
		if buf[0] != 1 || buf[n+1] != 2 {
			t.Fatalf("overwrote guard at n=%d", n)
		}
	}
}
