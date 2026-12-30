package search

import (
	"encoding/binary"
	"math"
	"testing"
)

// Test the SSE2 fallback even on machines that dispatch to AVX2.
func TestAMD64PackedCosineParts(t *testing.T) {
	check := func(t *testing.T, parts func([]byte, []float64) (float64, float64), dot func([]float64, []float64) float64) {
		t.Helper()
		for _, n := range []int{16, 32, 48, 96, 384, 768, 1536} {
			data := make([]byte, n*4+1)[1:]
			query := vectorWithAlignment(n, 8)
			copy(query, randomVec(n, 53))
			row := randomVec(n, 71)
			for i, x := range row {
				row[i] = float64(float32(x))
				binary.LittleEndian.PutUint32(data[i*4:], math.Float32bits(float32(x)))
			}
			d, norm := parts(data, query)
			if math.Float64bits(d) != math.Float64bits(dot(row, query)) || math.Float64bits(norm) != math.Float64bits(dot(row, row)) {
				t.Fatalf("reduction order differs at %d coordinates", n)
			}
			for i, bits := range []uint32{0x7f800000, 0xff800000, 0x7f800001} {
				lane := n - 1 - i
				binary.LittleEndian.PutUint32(data[4*lane:], bits)
				if _, norm := parts(data, query); !math.IsNaN(norm) && !math.IsInf(norm, 1) {
					t.Fatalf("nonfinite coordinate %d at length %d produced finite norm", lane, n)
				}
				binary.LittleEndian.PutUint32(data[4*lane:], 0)
			}
		}
	}
	t.Run("SSE2", func(t *testing.T) { check(t, packedCosineSSE2, vectorDotSSE2) })
	if vectorUseAVX2 {
		t.Run("AVX2", func(t *testing.T) { check(t, packedCosineAVX2, vectorDotAVX2) })
	}
}

func TestAMD64PackedCosineBatch(t *testing.T) {
	check := func(t *testing.T, batch func([][]byte, []float64, []PackedCosineSums), single func([]byte, []float64) (float64, float64)) {
		t.Helper()
		for _, dims := range []int{16, 64, 384, 1536} {
			query := vectorWithAlignment(dims, 8)
			copy(query, randomVec(dims, 103))
			data := make([][]byte, 33)
			for i := range data {
				data[i] = make([]byte, dims*4+i)[i:]
				for j, x := range randomVec(dims, int64(i)) {
					binary.LittleEndian.PutUint32(data[i][4*j:], math.Float32bits(float32(x)))
				}
			}
			// A nonfinite row must leave the following accumulators clean.
			binary.LittleEndian.PutUint32(data[1], 0x7f800001)
			binary.LittleEndian.PutUint32(data[11], 0xff800000)
			clear(data[17])
			for _, n := range []int{1, 3, 32, len(data)} {
				out := make([]PackedCosineSums, n+2)
				batch(data[:n], query, out[1:n+1])
				if out[0] != (PackedCosineSums{}) || out[n+1] != (PackedCosineSums{}) {
					t.Fatal("batch wrote outside output slice")
				}
				for i, row := range data[:n] {
					dot, norm2 := single(row, query)
					got := out[i+1]
					if math.Float64bits(got.Dot) != math.Float64bits(dot) || math.Float64bits(got.Norm2) != math.Float64bits(norm2) {
						t.Fatalf("batch of %d x %d, row %d: got %v, want (%g, %g)", n, dims, i, got, dot, norm2)
					}
				}
			}
		}
	}
	t.Run("SSE2", func(t *testing.T) { check(t, packedCosineBatchSSE2, packedCosineSSE2) })
	if vectorUseAVX2 {
		t.Run("AVX2", func(t *testing.T) { check(t, packedCosineBatchAVX2, packedCosineAVX2) })
	}
}
