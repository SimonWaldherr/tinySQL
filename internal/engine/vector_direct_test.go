package engine

import (
	"context"
	"errors"
	"testing"
	"unsafe"
)

func TestVecDirectSearchMatchesPacked(t *testing.T) {
	const rows, dims = 320, 8
	isolateVecColumnCacheForBudgetTest(t, 1)
	table, queries := hnswRecallCorpus(rows, dims, 2)
	table.Rows[1] = nil
	table.Rows[2][1] = nil
	table.Rows[3][1] = []float64{1, 2}
	table.Rows[4][1] = make([]float64, dims)
	table.Rows[5][1] = "[1,2,3,4,5,6,7,8]"
	table.Rows[6][1] = "invalid"
	table.Rows[7][1] = table.Rows[0][1]
	queries[0] = table.Rows[0][1].([]float64)
	for _, metric := range []string{"cosine", "l2", "manhattan", "dot"} {
		t.Run(metric, func(t *testing.T) {
			needNorm := metricNeedsNorms(metric)
			packed := buildVecColumnCache(table, 1, needNorm)
			direct := vecColumnForSearch("direct", table, 1, dims, needNorm)
			if direct.direct == nil || len(direct.segments) != 0 || &direct.vector(0)[0] != &queries[0][0] {
				t.Fatal("oversized column copied its vectors")
			}
			if direct.columnShape() != packed.columnShape() {
				t.Fatal("column statistics changed")
			}
			for _, mode := range []string{vecIndexFlat, vecIndexHNSW, vecIndexIVF} {
				t.Run(mode, func(t *testing.T) {
					defer purgeVectorCachesFor("direct", table.Name)
					defer purgeVectorCachesFor("packed", table.Name)
					for _, query := range queries {
						for _, k := range []int{1, 10, rows + 1} {
							a := vecSearchArgs{queryVec: query, metric: metric, indexMode: mode, k: k}
							search := func(tenant string, cache vecSearchColumnCacheEntry) []vecScoredRow {
								t.Helper()
								hits, err := vecSearchTopKWithIndex(t.Context(), tenant, table, 1, a, vectorL2Norm(query), cache)
								if err != nil {
									t.Fatal(err)
								}
								return hits
							}
							assertVecResultBits(t, search("direct", direct), search("packed", packed))
						}
					}
				})
			}
		})
	}
	if len(*vecSearchColumnCacheSnapshot.Load()) != 0 {
		t.Fatal("a direct view entered the shared column cache")
	}
}

func TestVecDirectColumnBudget(t *testing.T) {
	const rows, dims = 1024, 64
	table, _ := hnswRecallCorpus(rows, dims, 0)
	isolateVecColumnCacheForBudgetTest(t, rows*(dims*8+uint64(unsafe.Sizeof([]float64(nil)))+5))
	// Norms take the column over budget. VEC_WARM has no query width.
	packed := vecColumnForSearch("default", table, 1, dims, false)
	if packed.direct != nil || len(packed.segments) == 0 {
		t.Fatal("column without norms should fit")
	}
	direct := vecColumnForSearch("default", table, 1, 0, true)
	if direct.direct == nil || vecColumnForSearch("default", table, 1, dims, false).direct != nil {
		t.Fatal("cosine search should leave the smaller packed cache intact")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := vecSearchFlat(ctx, table.Rows, "cosine", direct.vector(0), 1, 10, direct); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scan: %v", err)
	}
	table.Rows = append(table.Rows, table.Rows...)
	table.Version++
	if vecColumnForSearch("default", table, 1, dims, false).direct == nil || len(*vecSearchColumnCacheSnapshot.Load()) != 0 {
		t.Fatal("column growth left an obsolete packed cache")
	}
}

func TestVecDirectFilteredANN(t *testing.T) {
	isolateVecColumnCacheForBudgetTest(t, 0)
	table, queries := hnswRecallCorpus(1024, 16, 2)
	packed := buildVecColumnCache(table, 1, true)
	for _, step := range []int{2, 5} {
		filter := &ragRowFilter{}
		for row := 1; row < len(table.Rows); row += step {
			filter.rows = append(filter.rows, row)
		}
		ctx := t.Context()
		direct := vecColumnForSearch("direct", table, 1, 16, true)
		idx, err := buildColdRAGFilteredANNIndex(ctx, "direct", table, 1, "cosine", 16, filter)
		if err != nil {
			t.Fatal(err)
		}
		if step == 5 && (idx.filteredCache == nil || idx.filteredCache.direct == nil || &idx.filteredCache.direct.ids[0] != &idx.filteredRows[0]) {
			t.Fatal("compact graph did not reuse its physical row IDs")
		}
		reference, err := buildRAGFilteredANNIndex(ctx, table, "cosine", 16, packed, filter)
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range []int{10, len(filter.rows) + 1} {
			for _, query := range queries {
				norm := vectorL2Norm(query)
				got, err := idx.searchFiltered(ctx, query, norm, k, direct, filter)
				if err != nil {
					t.Fatal(err)
				}
				want, err := reference.searchFiltered(ctx, query, norm, k, packed, filter)
				if err != nil {
					t.Fatal(err)
				}
				assertVecResultBits(t, got, want)
			}
		}
	}
}

func TestVecDirectFilteredANNMixedDimensions(t *testing.T) {
	isolateVecColumnCacheForBudgetTest(t, 0)
	isolateFilteredANNCache(t, ragFilteredANNDefaultBytes)
	table, _ := hnswRecallCorpus(16, 2, 0)
	table.Rows[5][1] = []float64{1, 2, 3}
	filter := &ragRowFilter{rows: []int{1, 5, 9, 13}}
	for _, row := range []int{1, 5, 9} {
		query := table.Rows[row][1].([]float64)
		idx, err := getRAGFilteredANNIndex(t.Context(), "default", table, 1, "l2", len(query), filter, vecSearchColumnCacheEntry{})
		if err != nil {
			t.Fatal(err)
		}
		hits, err := idx.searchFiltered(t.Context(), query, 0, 1, vecSearchColumnCacheEntry{}, filter)
		if err != nil || len(hits) != 1 || hits[0].rowIdx != row {
			t.Fatalf("query for row %d returned %v, err = %v", row, hits, err)
		}
	}
}
