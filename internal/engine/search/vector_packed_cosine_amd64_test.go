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
