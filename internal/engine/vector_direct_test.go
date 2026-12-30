package engine

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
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

func TestDirectPackedScan(t *testing.T) {
	table := storage.NewTable("chunks", []storage.Column{{Name: "embedding", Type: storage.BlobType}}, false)
	packed := func(a, b, c float32) []byte {
		buf := make([]byte, 12)
		for i, x := range []float32{a, b, c} {
			binary.LittleEndian.PutUint32(buf[i*4:], math.Float32bits(x))
		}
		return buf
	}
	var allowed []int
	for i := range 10001 {
		var cell any = packed(1, float32(i%13)-6, 0.5)
		switch i % 37 {
		case 0:
			cell = nil
		case 1:
			cell = packed(1, float32(math.NaN()), 0)
		case 2:
			cell = packed(1, 2, float32(math.Inf(-1)))
		case 3:
			cell = append(packed(1, 0, 0), 0)
		case 4:
			cell = []byte{1, 2, 3, 4}
		case 5:
			cell = packed(0, 0, 0)
		case 6:
			cell = []float64{1, 1, 1}
		case 7:
			cell = "[1,0,1]"
		}
		table.Rows = append(table.Rows, []any{cell})
		if i%2 != 0 {
			allowed = append(allowed, i)
		}
	}
	query := []float64{1, 0, 0.5}
	direct := directVecColumn(table, 0, len(table.Rows))
	for _, metric := range []string{"cosine", "dot", "l2", "manhattan"} {
		t.Run(metric, func(t *testing.T) {
			norm := vectorL2Norm(query)
			needNorm := metricNeedsNorms(metric)
			cached := buildVecColumnCache(table, 0, needNorm)
			for _, k := range []int{1, 10, 128} {
				run := func(column vecSearchColumnCacheEntry, filtered bool) []vecScoredRow {
					t.Helper()
					var hits []vecScoredRow
					var err error
					if filtered {
						hits, err = ragVecTopKAllowed(t.Context(), allowed, len(query), k, column, buildVecDistanceFunc(metric, query, norm), needNorm)
					} else {
						hits, err = vecSearchFlat(t.Context(), table.Rows, metric, query, norm, k, column)
					}
					if err != nil {
						t.Fatal(err)
					}
					return hits
				}
				for _, filtered := range []bool{false, true} {
					assertVecResultBits(t, run(direct, filtered), run(cached, filtered))
				}
			}
		})
	}
}

func TestDirectPackedScanBufferReuse(t *testing.T) {
	// A single worker should only need its heap and one buffer even when
	// the column is too large to keep decoded between searches.
	table := storage.NewTable("packed", []storage.Column{{Name: "v", Type: storage.BlobType}}, false)
	data := make([]byte, 4*64)
	binary.LittleEndian.PutUint32(data, math.Float32bits(1))
	for range 4096 {
		table.Rows = append(table.Rows, []any{data})
	}
	query := make([]float64, 64)
	query[0] = 1
	dist := buildVecDistanceFunc("cosine", query, 1)
	cache := directVecColumn(table, 0, len(table.Rows))
	allocs := testing.AllocsPerRun(3, func() {
		h, err := vecSearchTopKRange(t.Context(), nil, 0, len(table.Rows), len(query), 10, cache, dist, true)
		if err != nil || len(h) != 10 || h[0].distance != 0 {
			t.Fatalf("hits %v, error %v", h, err)
		}
	})
	if allocs > 32 {
		t.Errorf("got %.0f allocations for one worker, expected bounded scratch space", allocs)
	}
}

func packedANNCorpus(rows, dims, queries int) (*storage.Table, [][]float64) {
	table, vectors := hnswRecallCorpus(rows, dims, queries)
	table.Cols[1].Type = storage.BlobType
	for _, row := range table.Rows {
		data := make([]byte, 4*dims)
		for j, x := range row[1].([]float64) {
			binary.LittleEndian.PutUint32(data[j*4:], math.Float32bits(float32(x)))
		}
		row[1] = data
	}
	return table, vectors
}

func TestPackedEmbeddingScanParity(t *testing.T) {
	const dims = 97 // six SIMD blocks and a scalar tail
	table, queries := packedANNCorpus(2*vecBuildChunkRows+1, dims, 3)
	for i, lane := range []int{0, 15, 16, 95, 96} {
		blob := table.Rows[vecBuildChunkRows-2+i][1].([]byte)
		binary.LittleEndian.PutUint32(blob[4*lane:], 0x7f800001)
	}
	table.Rows[0][1] = []byte{1, 2, 3}
	table.Rows[1][1] = nil
	segment := buildVecColumnSegmentParallel(table.Rows, 1, true, 0, 2)
	if got, want := len(segment.data), (len(table.Rows)-7)*dims; got != want {
		t.Fatalf("reserved %d coordinates, want %d", got, want)
	}
	direct := directVecColumn(table, 1, len(table.Rows))
	cached := vecSearchColumnCacheEntry{rows: len(table.Rows), segments: []vecColumnSegment{segment}, normsReady: true}
	for _, query := range queries {
		run := func(column vecSearchColumnCacheEntry) []vecScoredRow {
			t.Helper()
			hits, err := vecSearchFlat(t.Context(), table.Rows, "cosine", query, vectorL2Norm(query), 10, column)
			if err != nil || len(hits) != 10 {
				t.Fatalf("got %d hits, err %v", len(hits), err)
			}
			return hits
		}
		assertVecResultBits(t, run(direct), run(cached))
	}
}

func TestPackedCosineFilteredScan(t *testing.T) {
	const dims, count = 96, 8192
	isolateVecColumnCacheForBudgetTest(t, 1)
	table, queries := packedANNCorpus(count, dims, 2)
	// Mix physical representations and malformed cells in every search.
	table.Rows[9][1] = nil
	table.Rows[1][1] = append(table.Rows[1][1].([]byte), 0)
	table.Rows[2][1] = make([]byte, dims*4)
	table.Rows[3][1] = queries[0]
	encoded, err := json.Marshal(queries[0])
	if err != nil {
		t.Fatal(err)
	}
	table.Rows[4][1] = string(encoded)
	binary.LittleEndian.PutUint32(table.Rows[5][1].([]byte)[4*63:], 0x7f800001)
	table.Rows[6][1] = table.Rows[7][1]
	packed := buildVecColumnCache(table, 1, true)
	direct := directVecColumn(table, 1, count)
	for _, query := range queries {
		norm := vectorL2Norm(query)
		dist := buildVecDistanceFunc("cosine", query, norm)
		for _, size := range []int{32, 513, 5003, count} {
			ids := make([]int, size)
			for i := range ids {
				ids[i] = i
			}
			ids[size-1] = count - 1
			k := min(size, 64)
			want, err := ragVecTopKAllowed(t.Context(), ids, dims, k, packed, dist, true)
			if err != nil {
				t.Fatal(err)
			}
			var got []vecScoredRow
			if size == count {
				got, err = vecSearchFlat(t.Context(), table.Rows, "cosine", query, norm, k, direct)
			} else {
				args := vecSearchArgs{colName: table.Cols[1].Name, queryVec: query, k: k, metric: "cosine", indexMode: vecIndexFlat}
				got, err = ragVecSearchCandidatesFiltered(t.Context(), ExecEnv{}, args, table, &ragRowFilter{rows: ids})
			}
			if err != nil {
				t.Fatal(err)
			}
			assertVecResultBits(t, got, want)
		}
	}
}

func TestPackedCosineBatchSelection(t *testing.T) {
	const dims, count = 64, 389
	table, queries := packedANNCorpus(count, dims, 1)
	query, ok := packedSearchVector(table.Rows[0][1].([]byte))
	if !ok {
		t.Fatal("invalid fixture")
	}
	// A native row can be scored before earlier packed rows from the
	// same batch. Ties still use physical ID, even in a reversed filter.
	table.Rows[1][1] = query
	table.Rows[3][1] = table.Rows[0][1]
	table.Rows[12][1] = []byte{1, 2}
	table.Rows[30] = nil
	table.Rows[64][1] = make([]byte, 4*dims)
	binary.LittleEndian.PutUint32(table.Rows[200][1].([]byte), 0x7f800001)
	packed := buildVecColumnCache(table, 1, true)
	ids := make([]int, 0, count)
	for id := count - 1; id >= 0; id-- {
		if id%3 != 2 {
			ids = append(ids, id)
		}
	}
	ids[42], ids[70] = -1, count
	for _, q := range [][]float64{query, queries[0]} {
		norm := vectorL2Norm(q)
		distance := buildVecDistanceFunc("cosine", q, norm)
		for _, k := range []int{1, 10, count} {
			want, err := ragVecTopKAllowed(t.Context(), ids, dims, k, packed, distance, true)
			if err != nil {
				t.Fatal(err)
			}
			opts := ragVecTableScanOptions{needNorm: true, query: q, queryNorm: norm}
			got, handled, err := ragVecTopKTableRows(t.Context(), table, 1, ids, dims, k, distance, opts)
			if !handled || err != nil {
				t.Fatalf("handled=%t err=%v", handled, err)
			}
			assertVecResultBits(t, got, want)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, handled, err := (vecPackedSelection{}).scan(ctx, table.Rows, 1, 0, count, 10, query, vectorL2Norm(query)); !handled || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled packed scan: handled=%t err=%v", handled, err)
	}
}

func TestVecDirectPackedANN(t *testing.T) {
	t.Run("partial", func(t *testing.T) { testVecDirectPackedANN(t, 33) })
	t.Run("full", func(t *testing.T) { testVecDirectPackedANN(t, 96) })
}

func testVecDirectPackedANN(t *testing.T, dims int) {
	table, queries := packedANNCorpus(512, dims, 4)
	table.Rows[5][1] = make([]byte, dims*4-1)
	table.Rows[6][1] = make([]byte, dims*4+1)
	binary.LittleEndian.PutUint32(table.Rows[7][1].([]byte), math.Float32bits(float32(math.Inf(1))))
	table.Rows[8][1] = queries[0]
	packed := buildVecColumnCache(table, 1, true)
	direct := directVecColumn(table, 1, len(table.Rows))
	for _, mode := range []string{vecIndexHNSW, vecIndexIVF} {
		t.Run(mode, func(t *testing.T) {
			defer purgeVectorCachesFor("packed-ann", table.Name)
			for _, query := range queries {
				args := vecSearchArgs{queryVec: query, metric: "cosine", indexMode: mode, k: 10}
				run := func(cache vecSearchColumnCacheEntry) []vecScoredRow {
					t.Helper()
					hits, err := vecSearchTopKWithIndex(t.Context(), "packed-ann", table, 1, args, vectorL2Norm(query), cache)
					if err != nil {
						t.Fatal(err)
					}
					return hits
				}
				assertVecResultBits(t, run(direct), run(packed))
			}
		})
	}

	// A compact graph addresses rows through a physical ID map. Bad
	// vectors must never reuse the preceding candidate's decoded values.
	direct.direct.ids = []int{20, 5, 6, 7, 8, 41}
	direct.rows = len(direct.direct.ids)
	for _, metric := range []string{"cosine", "dot", "l2", "manhattan"} {
		query := queries[0]
		norm := vectorL2Norm(query)
		scorer := func(c *vecSearchColumnCacheEntry) vecRowScorer {
			return newVecRowScorer(metric, query, norm, newVecRowResolver(c, metricNeedsNorms(metric)))
		}
		a, b := scorer(&direct), scorer(&packed)
		for i, physical := range direct.direct.ids {
			got, ok := a.distance(i)
			want, valid := b.distance(physical)
			if ok != valid || math.Float64bits(got) != math.Float64bits(want) {
				t.Fatalf("%s row %d: got (%g,%t), want (%g,%t)", metric, physical, got, ok, want, valid)
			}
		}
		if n := testing.AllocsPerRun(5, func() {
			for range 100 {
				a.distance(0)
				a.distance(5)
			}
		}); n != 0 {
			t.Fatalf("%s: %.0f allocations after scorer warmup", metric, n)
		}
	}
}
