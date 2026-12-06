package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
)

func referenceVecSegmentScan(ctx context.Context, rows [][]any, start, end, dims, k int, cache vecSearchColumnCacheEntry, distance vecDistanceFunc, needNorm bool) (vecScoredHeap, error) {
	heap := newScoredHeap(k, end-start)
	for row := start; row < end; row++ {
		if row&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		vector, norm, valid := cache.resolveRow(row, needNorm)
		if !valid || len(vector) != dims {
			continue
		}
		dist, ok := distance(vector, norm)
		if ok {
			pushTopK(heap, row, dist, k)
		}
	}
	return *heap, nil
}

func segmentScanCache(rows [][]any, boundaries []int, includeNorms bool) vecSearchColumnCacheEntry {
	cache := vecSearchColumnCacheEntry{rows: len(rows), normsReady: includeNorms}
	start := 0
	for _, end := range boundaries {
		cache.segments = append(cache.segments, buildVecColumnSegment(rows[start:end], 0, includeNorms, start))
		start = end
	}
	return cache
}

func TestVecCosineFlatScanMatchesGeneric(t *testing.T) {
	rows := [][]any{
		{nil}, {[]float64{1}}, {[]float64{0, 0}}, {[]float64{1, 2}},
		{[]float64{math.NaN(), 1}}, {[]float64{math.Inf(1), 2}},
		{[]float64{math.SmallestNonzeroFloat64, 0}},
		{[]float64{math.MaxFloat64, math.MaxFloat64}},
	}
	for i := range 128 {
		rows = append(rows, []any{[]float64{1, float64(i % 5)}})
	}
	for i := range 32 {
		// Adjacent distances can round to the same value after subtracting
		// cosine similarity from one. The earlier physical row still wins.
		rows = append(rows, []any{[]float64{1, float64(31-i) * 0x1p-30}})
	}
	for _, ends := range [][]int{{len(rows)}, {5, 65, 65, len(rows)}} {
		cache := segmentScanCache(rows, ends, true)
		for _, query := range [][]float64{{1, 2}, {1, 0}, {-1, 0}, {0, 0}, {math.MaxFloat64, 1}} {
			norm := vectorL2Norm(query)
			for _, k := range []int{1, 7, 64, len(rows) + 1} {
				got, err := vecSearchFlat(t.Context(), rows, "cosine", query, norm, k, cache)
				want, refErr := vecSearchTopK(t.Context(), rows, len(query), k, cache, buildVecDistanceFunc("cosine", query, norm), true)
				if err != nil || refErr != nil || !slices.EqualFunc(got, want, func(a, b vecScoredRow) bool {
					return a.rowIdx == b.rowIdx && math.Float64bits(a.distance) == math.Float64bits(b.distance)
				}) {
					t.Fatalf("segments=%v query=%v k=%d: got %v/%v, want %v/%v", ends, query, k, got, err, want, refErr)
				}
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := vecSearchFlat(ctx, rows, "cosine", []float64{1, 0}, 1, 5, cache); !errors.Is(err, context.Canceled) {
			t.Fatalf("segments=%v: got %v, want context cancellation", ends, err)
		}
	}
}

func TestVecCosinePackedScanPreservesWideScoresAcrossNorms(t *testing.T) {
	const dims = 96
	makeVector := func(scale float64, phase int) []float64 {
		vector := make([]float64, dims)
		vector[0] = scale
		for i := 1; i < dims; i++ {
			vector[i] = scale * math.Cos(float64(i+phase)*0.12)
		}
		return vector
	}
	var rows [][]any
	for phase := range 12 {
		for _, scale := range []float64{1, 0x1p-256, 0x1p256, 1e-200, 1e200, math.SmallestNonzeroFloat64, math.Inf(1), math.NaN(), 0} {
			rows = append(rows, []any{makeVector(scale, phase)})
		}
	}
	cache := segmentScanCache(rows, []int{20, 72, len(rows)}, true)
	for _, scale := range []float64{1, 1e-200, 1e200, 0} {
		query := makeVector(scale, 3)
		norm := vectorL2Norm(query)
		for _, k := range []int{1, 20, len(rows) + 1} {
			got, err := vecSearchFlat(t.Context(), rows, "cosine", query, norm, k, cache)
			want, refErr := vecSearchTopK(t.Context(), rows, dims, k, cache, buildVecDistanceFunc("cosine", query, norm), true)
			if err != nil || refErr != nil || !slices.EqualFunc(got, want, func(a, b vecScoredRow) bool {
				return a.rowIdx == b.rowIdx && math.Float64bits(a.distance) == math.Float64bits(b.distance)
			}) {
				t.Fatalf("scale=%g k=%d: packed cosine differs from generic ranking (%v, %v)", scale, k, err, refErr)
			}
		}
	}
}

func TestVecSegmentScanMatchesResolver(t *testing.T) {
	rows := [][]any{
		{[]float64{1, 2}}, {nil}, {}, {"not a vector"}, {[]float64{1}},
		{[]float64{0, 0}}, {[]float64{1, 2}}, {[]float64{math.NaN(), 1}},
		{[]float64{math.Inf(1), 2}}, {[]float64(nil)}, {[]float64{math.SmallestNonzeroFloat64, 0}},
		{[]float64{-1, -2}}, {[]float64{1, 2}},
	}
	for _, normsReady := range []bool{false, true} {
		for _, boundaries := range [][]int{{len(rows)}, {2, 5, 5, 8, len(rows)}} {
			base := segmentScanCache(rows, boundaries, normsReady)
			cases := map[string]vecSearchColumnCacheEntry{"direct": base}
			withGap := base
			withGap.segments = []vecColumnSegment{
				buildVecColumnSegment(rows[:3], 0, normsReady, 0),
				buildVecColumnSegment(rows[6:], 0, normsReady, 6),
			}
			cases["gap"] = withGap
			withOverlap := base
			withOverlap.segments = []vecColumnSegment{
				buildVecColumnSegment(rows[:8], 0, normsReady, 0),
				buildVecColumnSegment(rows[6:], 0, normsReady, 6),
			}
			cases["overlap"] = withOverlap
			withOverrides := base
			withOverrides.overrides = map[int]vecColumnOverride{
				0: {vector: []float64{-2, 1}, norm: math.Sqrt(5), valid: true},
				5: {},
				6: {vector: []float64{1}, norm: 1, valid: true},
			}
			cases["overrides"] = withOverrides
			withOverrides.overrideRows = []int{0, 5, 6}
			cases["indexed overrides"] = withOverrides
			for name, cache := range cases {
				if got := cache.directScanSegments(0, len(rows)); got != (name == "direct") {
					t.Fatalf("%s direct scan eligibility = %t", name, got)
				}
				for _, metric := range []string{"cosine", "l2", "manhattan", "dot"} {
					for _, query := range [][]float64{{1, 2}, nil} {
						distance := buildVecDistanceFunc(metric, query, vectorL2Norm(query))
						for _, bounds := range [][2]int{{0, len(rows)}, {1, len(rows) - 1}, {2, 2}, {4, 9}, {len(rows), len(rows)}} {
							for _, k := range []int{1, 3, 20} {
								got, err := vecSearchTopKRange(t.Context(), rows, bounds[0], bounds[1], len(query), k, cache, distance, metric == "cosine")
								want, wantErr := referenceVecSegmentScan(t.Context(), rows, bounds[0], bounds[1], len(query), k, cache, distance, metric == "cosine")
								gotRows, wantRows := topKFromHeap(&got, k), topKFromHeap(&want, k)
								if err != nil || wantErr != nil || len(gotRows) != len(wantRows) {
									t.Fatalf("norms=%t segments=%d case=%s metric=%s dims=%d bounds=%v k=%d: got %v/%v, want %v/%v", normsReady, len(boundaries), name, metric, len(query), bounds, k, gotRows, err, wantRows, wantErr)
								}
								for i := range gotRows {
									if gotRows[i].rowIdx != wantRows[i].rowIdx || math.Float64bits(gotRows[i].distance) != math.Float64bits(wantRows[i].distance) {
										t.Fatalf("norms=%t segments=%d case=%s metric=%s dims=%d bounds=%v k=%d: got %v, want %v", normsReady, len(boundaries), name, metric, len(query), bounds, k, gotRows, wantRows)
									}
								}
							}
						}
					}
				}
			}
		}
	}
}

func TestVecSegmentScanPreservesCancellationCadence(t *testing.T) {
	rows := make([][]any, 3073)
	for i := range rows {
		rows[i] = []any{[]float64{float64(i)}}
	}
	for _, gap := range []bool{false, true} {
		cache := segmentScanCache(rows, []int{500, 900, 2300, len(rows)}, false)
		if gap {
			cache.segments = append(cache.segments[:1:1], cache.segments[2:]...)
		}
		var counts [2]int
		for mode := range counts {
			ctx, cancel := context.WithCancel(t.Context())
			distance := func(vector []float64, _ float64) (float64, bool) {
				counts[mode]++
				if counts[mode] == 5 {
					cancel()
				}
				return vector[0], true
			}
			var err error
			if mode == 0 {
				_, err = referenceVecSegmentScan(ctx, rows, 37, len(rows), 1, 20, cache, distance, false)
			} else {
				_, err = vecSearchTopKRange(ctx, rows, 37, len(rows), 1, 20, cache, distance, false)
			}
			cancel()
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("gap=%t mode=%d: expected cancellation, got %v", gap, mode, err)
			}
		}
		if counts[0] != counts[1] {
			t.Fatalf("gap=%t distance calls before cancellation: %v", gap, counts)
		}
	}
}

func TestVecSegmentScanAppendAndUpdateSQL(t *testing.T) {
	db := setupTestDB()
	const name = "segment_scan_docs"
	t.Cleanup(func() { purgeVectorCachesFor("default", name) })
	execSQL(t, db, `CREATE TABLE segment_scan_docs (id INT, embedding VECTOR)`)
	execSQL(t, db, `INSERT INTO segment_scan_docs VALUES (0, '[4,0]'), (1, '[3,0]'), (2, '[2,0]'), (3, '[1,0]')`)
	table, err := db.Get("default", name)
	if err != nil {
		t.Fatal(err)
	}
	getVecColumnCache("default", table, 1, false)
	execSQL(t, db, `INSERT INTO segment_scan_docs VALUES (4, '[0,0]'), (5, '[5,0]'), (6, NULL)`)
	query := `SELECT id, _vec_distance FROM VEC_SEARCH('segment_scan_docs', 'embedding', '[0,0]', 4, 'l2', 'flat')`
	check := func(want []int) {
		result := execSQL(t, db, query)
		if len(result.Rows) != len(want) {
			t.Fatalf("result ids = %v, want %v", result.Rows, want)
		}
		for i, id := range want {
			if fmt.Sprint(result.Rows[i]["id"]) != fmt.Sprint(id) {
				t.Fatalf("result ids = %v, want %v", result.Rows, want)
			}
		}
	}
	check([]int{4, 3, 2, 1})
	table, _ = db.Get("default", name)
	cache := getVecColumnCache("default", table, 1, false)
	if len(cache.segments) < 2 || !cache.directScanSegments(0, len(table.Rows)) {
		t.Fatal("append-only SQL did not exercise segmented scan")
	}
	execSQL(t, db, `UPDATE segment_scan_docs SET embedding = '[0.5,0]' WHERE id = 0`)
	check([]int{4, 0, 3, 2})
	table, _ = db.Get("default", name)
	cache = getVecColumnCache("default", table, 1, false)
	if len(cache.overrides) != 1 || len(cache.overrideRows) != 1 || cache.overrideRows[0] != 0 {
		t.Fatal("UPDATE did not index the changed embedding")
	}
}
