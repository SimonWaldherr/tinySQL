package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"
)

func TestPackedFlatRows(t *testing.T) {
	const count = 321 // five complete batches and a single row
	for _, dims := range []int{16, 64, 97, 384} {
		t.Run(fmt.Sprint(dims), func(t *testing.T) {
			table, queries := packedANNCorpus(count, dims, 1)
			// A tied pair crosses the boundary between the fast prefix and
			// a batch that needs the ordinary mixed-column scorer.
			table.Rows[count-1][1] = table.Rows[0][1]
			table.Rows[61][1] = make([]byte, dims*4)
			for i, bits := range []uint32{0x7f800001, 0xff800000, 0x7f800000} {
				binary.LittleEndian.PutUint32(table.Rows[62+i][1].([]byte)[4*(dims-1):], bits)
			}
			direct := directVecColumn(table, 1, count)
			near, _ := vecRowValue(table.Rows[0][1])
			near[0] = math.Nextafter(near[0], math.Inf(1))
			huge := make([]float64, dims)
			huge[0] = math.MaxFloat64
			check := func(query []float64, metric string) {
				t.Helper()
				norm := vectorL2Norm(query)
				dist := buildVecDistanceFunc(metric, query, norm)
				for _, k := range []int{1, 10, count} {
					got, err := vecSearchFlat(t.Context(), table.Rows, metric, query, norm, k, direct)
					if err != nil {
						t.Fatal(err)
					}
					want, err := vecSearchTopK(t.Context(), table.Rows, dims, k, direct, dist, metric == "cosine")
					if err != nil {
						t.Fatal(err)
					}
					assertVecResultBits(t, got, want)
				}
			}
			for _, metric := range []string{"cosine", "dot", "l2"} {
				check(queries[0], metric)
				check(near, metric)
				check(make([]float64, dims), metric)
			}
			check(huge, "l2")
			table.Rows[175][1] = queries[0]
			table.Rows[176][1] = nil
			table.Rows[177][1] = []byte{1, 2, 3}
			table.Rows[178] = nil
			for _, metric := range []string{"cosine", "dot", "l2"} {
				check(queries[0], metric)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := vecSearchFlat(ctx, table.Rows, "l2", queries[0], 0, 10, direct); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled search returned %v", err)
			}
		})
	}
}
