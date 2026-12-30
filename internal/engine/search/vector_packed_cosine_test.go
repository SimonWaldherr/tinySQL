package search

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestPackedCosineDistance(t *testing.T) {
	var scratch []float64
	for _, n := range []int{1, 15, 16, 17, 32, 63, 64, 96, 97, 128, 384, 768, 1536} {
		data := make([]byte, n*4+1)[1:]
		row := randomVec(n, 31)
		for i, x := range row {
			row[i] = float64(float32(x))
			binary.LittleEndian.PutUint32(data[i*4:], math.Float32bits(float32(x)))
		}
		query := randomVec(n, 17)
		check := func() {
			t.Helper()
			norm := VectorNorm(query)
			similarity, ok := VectorCosineWithNorms(row, query, VectorNorm(row), norm)
			ok = ok && !math.IsNaN(similarity)
			got, valid := PackedCosineDistance(data, query, norm, &scratch)
			if ok != valid || valid && math.Float64bits(got) != math.Float64bits(1-similarity) {
				t.Fatalf("dims=%d, norm=%g: got (%g,%t), want (%g,%t)", n, norm, got, valid, 1-similarity, ok)
			}
		}
		check()
		for _, x := range []float64{math.SmallestNonzeroFloat64, math.MaxFloat64, 0, math.NaN(), math.Inf(1)} {
			clear(query)
			query[0] = x
			check()
		}
		if _, ok := PackedCosineDistance(append(data, 0), query, 1, &scratch); ok {
			t.Fatal("accepted trailing byte")
		}
		if _, ok := PackedCosineDistance(data[:len(data)-4], query, 1, &scratch); ok {
			t.Fatal("accepted short input")
		}
	}
}

func TestPackedCosineInvalidRows(t *testing.T) {
	const dims = 96
	data := make([]byte, dims*4)
	q := randomVec(dims, 19)
	norm := VectorNorm(q)
	var scratch []float64
	if _, valid := PackedCosineDistance(data, q, norm, &scratch); valid {
		t.Fatal("accepted zero vector")
	}
	for i := range dims {
		for _, bits := range []uint32{0x7f800000, 0xff800000, 0x7fc00000, 0x7f800001} {
			binary.LittleEndian.PutUint32(data[i*4:], bits)
			if _, ok := PackedCosineDistance(data, q, norm, &scratch); ok {
				t.Fatalf("accepted non-finite value %x in lane %d", bits, i)
			}
		}
		binary.LittleEndian.PutUint32(data[i*4:], math.Float32bits(1))
	}
}
