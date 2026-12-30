package engine

import (
	"fmt"
	"runtime"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/engine/search"
)

// Separate cache construction from a scan that borrows BLOBs directly.
// Each query visits the same physical rows with a different query vector.
func BenchmarkPackedEmbedding(b *testing.B) {
	const rows = 4096
	for _, dims := range []int{96, 768} {
		b.Run(fmt.Sprint(dims), func(b *testing.B) {
			table, queries := packedANNCorpus(rows, dims, 16)
			const col = 1
			payload := table.Rows[0][col].([]byte)
			b.Run("validate", func(b *testing.B) {
				b.SetBytes(int64(len(payload)))
				for b.Loop() {
					if !search.ValidPackedVector(payload) {
						b.Fatal("invalid fixture")
					}
				}
			})
			b.Run("cache", func(b *testing.B) {
				b.SetBytes(int64(rows * len(payload)))
				for b.Loop() {
					segment := buildVecColumnSegment(table.Rows, col, true, 0)
					if len(segment.data) != rows*dims || segment.norms[rows-1] == 0 {
						b.Fatal("incomplete segment")
					}
					runtime.KeepAlive(segment)
				}
			})
			b.Run("trainingIDs", func(b *testing.B) {
				b.SetBytes(int64(rows * len(payload)))
				column := directVecColumn(table, col, rows)
				for b.Loop() {
					ids, err := validVectorRows(b.Context(), column, dims)
					if err != nil || ids.count != rows {
						b.Fatalf("got %d rows, err %v", ids.count, err)
					}
				}
			})
			b.Run("scan", func(b *testing.B) {
				b.SetBytes(int64(rows * len(payload)))
				column := directVecColumn(table, col, rows)
				i := 0
				for b.Loop() {
					query := queries[i%len(queries)]
					i++
					hits, err := vecSearchFlat(b.Context(), table.Rows, "cosine", query, vectorL2Norm(query), 10, column)
					if err != nil || len(hits) != 10 {
						b.Fatalf("got %d hits, err %v", len(hits), err)
					}
				}
			})
		})
	}
}

func BenchmarkBinaryQuantize768(b *testing.B) {
	table, _ := packedANNCorpus(256, 768, 1)
	var calls [256]*FuncCall
	for i, row := range table.Rows {
		v, ok := packedSearchVector(row[1].([]byte))
		if !ok {
			b.Fatal("invalid fixture")
		}
		calls[i] = &FuncCall{Name: "VEC_BINARY_QUANTIZE", Args: []Expr{&Literal{Val: v}}}
	}
	i := 0
	for b.Loop() {
		q, err := evalVecBinaryQuantize(ExecEnv{}, calls[i%len(calls)], nil)
		if err != nil {
			b.Fatal(err)
		}
		runtime.KeepAlive(q)
		i++
	}
}
