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

func TestPackedCosineBatch(t *testing.T) {
	for _, dims := range []int{16, 64, 96, 384, 1536} {
		query := randomVec(dims, 19)
		data := make([][]byte, 65)
		out := make([]PackedCosineSums, len(data)+1)
		for i := range data {
			data[i] = make([]byte, dims*4+1)[1:]
			for j, x := range randomVec(dims, int64(i)) {
				binary.LittleEndian.PutUint32(data[i][4*j:], math.Float32bits(float32(x)))
			}
		}
		_, _, supported := packedCosineParts(data[0], query)
		for _, size := range []int{1, 3, 32, 63, 64, 65} {
			clear(out)
			if PackedCosineBatch(data[:size], query, out) != supported {
				t.Fatal("inconsistent SIMD dispatch")
			}
			if !supported {
				continue
			}
			for i, row := range data[:size] {
				dot, norm2, _ := packedCosineParts(row, query)
				if out[i] != (PackedCosineSums{dot, norm2}) {
					t.Fatalf("dims=%d size=%d row=%d: unexpected dot product or norm", dims, size, i)
				}
			}
			if out[size] != (PackedCosineSums{}) {
				t.Fatal("wrote past last row")
			}
		}
		if PackedCosineBatch(nil, query, out) || PackedCosineBatch(data, query, out[:1]) ||
			PackedCosineBatch(data, nil, out) || PackedCosineBatch(data, query[1:], out) {
			t.Fatal("accepted invalid batch shape")
		}
		data[31] = data[31][1:]
		if PackedCosineBatch(data, query, out) {
			t.Fatal("accepted short row")
		}
	}
}
