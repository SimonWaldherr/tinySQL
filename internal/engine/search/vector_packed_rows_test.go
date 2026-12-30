package search

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestPackedRowBatch(t *testing.T) {
	t.Logf("vector backend %s", VectorMathBackend)
	var batch PackedRowBatch
	for _, dims := range []int{16, 32, 64, 96, 384, 1536} {
		query := randomVec(dims, 17)
		rows := make([][]any, len(batch.Sums))
		for i := range rows {
			data := make([]byte, dims*4+1)[1:]
			for j, x := range randomVec(dims, int64(i)) {
				binary.LittleEndian.PutUint32(data[4*j:], math.Float32bits(float32(x)))
			}
			rows[i] = []any{nil, data}
		}
		for _, size := range []int{1, 3, 7, 63, 64} {
			for _, l2 := range []bool{false, true} {
				if !batch.Score(rows[:size], 1, query, l2) {
					if VectorMathBackend == "arm64-neon" || VectorMathBackend == "amd64-avx2-fma" || VectorMathBackend == "amd64-sse2" {
						t.Fatalf("batch unavailable for %s", VectorMathBackend)
					}
					continue
				}
				v := make([]float64, dims)
				for i, row := range rows[:size] {
					if !DecodePackedVector(v, row[1].([]byte)) {
						t.Fatal("invalid fixture")
					}
					if l2 {
						if got, want := batch.L2[i], VectorL2Squared(v, query); math.Float64bits(got) != math.Float64bits(want) {
							t.Fatalf("dims=%d row=%d: L2 squared %g, want %g", dims, i, got, want)
						}
					} else if batch.Sums[i] != (PackedCosineSums{VectorDot(v, query), VectorDot(v, v)}) {
						t.Fatalf("dims=%d row=%d: incorrect dot product or norm", dims, i)
					}
				}
			}
		}
		if batch.Score(nil, 1, query, true) || batch.Score(append(rows, rows[0]), 1, query, true) ||
			batch.Score(rows, -1, query, true) || batch.Score(rows, 2, query, false) || batch.Score(rows, 1, query[1:], true) {
			t.Fatal("invalid batch accepted")
		}
		for _, cell := range []any{nil, query, make([]byte, dims*4-1), make([]byte, dims*4+1)} {
			rows[len(rows)-1][1] = cell
			if batch.Score(rows, 1, query, true) || batch.Score(rows, 1, query, false) {
				t.Fatal("invalid final row accepted")
			}
		}
	}
}
