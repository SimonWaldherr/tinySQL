package engine

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRAGMediumFilteredVectorSearch(t *testing.T) {
	testRAGDirectVectorSearch(t, "rag_medium_exact_vector", 2048, 16)
}

func TestRAGParallelFilteredVectorSearch(t *testing.T) {
	// Split an uneven number of permitted rows across workers. The last
	// row exercises fallback after other workers have already scored hits.
	testRAGDirectVectorSearch(t, "rag_parallel_exact_vector", 4*5003, 4)
}

func TestRAGCanceledScanSkipsLegacyFallback(t *testing.T) {
	table := storage.NewTable("mixed", []storage.Column{{Name: "v", Type: storage.VectorType}}, false)
	table.Rows = [][]any{{[]float64{1}}, {"[2]"}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	distance := func([]float64, float64) (float64, bool) {
		cancel()
		return 0, true
	}
	hits, handled, err := ragVecTopKTableRows(ctx, table, 0, []int{0, 1}, 1, 1, distance, ragVecTableScanOptions{nativeOnly: true})
	if !handled || !errors.Is(err, context.Canceled) || len(hits) != 0 {
		t.Fatalf("canceled before legacy cell: handled=%t, hits=%v, err=%v", handled, hits, err)
	}
}

func testRAGDirectVectorSearch(t *testing.T, name string, rows, stride int) {
	t.Helper()
	const tenant = "default"
	cols := []storage.Column{
		{Name: "embedding", Type: storage.VectorType},
		{Name: "scope", Type: storage.IntType},
	}
	table := storage.NewTable(name, cols, false)
	for i := range rows {
		v := []float64{1, 0, 0, 0}
		if i%stride == 1 {
			v = []float64{1, float64(i%7 - 3), 0.25, 0}
		}
		table.Rows = append(table.Rows, []any{v, i % stride})
	}
	buildFilter := func() *ragRowFilter {
		t.Helper()
		filter, err := ragBuildRowFilter(table, &ragPreFilterOptions{Equals: map[string]any{"scope": 1}})
		if err != nil {
			t.Fatal(err)
		}
		return filter
	}
	filter := buildFilter()
	table.Rows[filter.rows[0]] = []any{nil, 1}
	table.Rows[filter.rows[1]] = []any{[]float64{1, 2, 3}, 1}
	t.Cleanup(func() {
		for _, tableName := range []string{name, name + "_reference"} {
			purgeVectorCachesFor(tenant, tableName)
			purgeRAGPreFilterCachesFor(tableName)
		}
	})
	env := ExecEnv{tenant: tenant}
	args := vecSearchArgs{colName: "embedding", queryVec: []float64{1, 0, 0, 0}, k: 7, metric: "cosine", indexMode: "flat"}
	cacheKey := vecSearchColumnCacheKey{source: table, tenant: tenant, table: name, colIdx: 0}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ragVecSearchCandidatesFiltered(ctx, env, args, table, filter); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled cold direct search: %v", err)
	}
	if filter.vectorNorms.Load() != nil {
		t.Fatal("canceled query published a norm memo")
	}

	check := func(source *storage.Table, a vecSearchArgs) {
		t.Helper()
		reference := storage.NewTable(name+"_reference", cols, false)
		reference.Rows = source.Rows
		getVecColumnCache(tenant, reference, 0, a.metric == "cosine")
		want, err := ragVecSearchCandidatesFiltered(t.Context(), env, a, reference, filter)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			got, err := ragVecSearchCandidatesFiltered(t.Context(), env, a, source, filter)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("metric=%s dims=%d: got=%v want=%v err=%v", a.metric, len(a.queryVec), got, want, err)
			}
		}
	}
	for _, metric := range []string{"cosine", "l2", "manhattan", "dot"} {
		a := args
		a.metric = metric
		check(table, a)
	}
	if _, warm := currentVecColumnCache(cacheKey, false); warm {
		t.Fatal("authorized scan built a full vector column")
	}
	memo := filter.vectorNorms.Load()
	if memo == nil || len(memo.values) != len(filter.rows) || memo.values[0] != 0 || memo.values[1] != 0 || memo.values[2] == 0 {
		t.Fatalf("incorrect memo for %d allowed vectors", len(filter.rows))
	}
	// An internal caller can reuse a filter with a different table, even when
	// the name, version and column happen to be equal.
	other := storage.NewTable(name, cols, false)
	other.Version = table.Version
	other.Rows = append([][]any(nil), table.Rows...)
	other.Rows[filter.rows[2]] = []any{[]float64{25, 0, 0, 0}, 1}
	check(other, args)
	if filter.vectorNorms.Load() != memo {
		t.Fatal("a detached filter replaced the source's norm memo")
	}
	check(table, args)
	short := args
	short.queryVec = []float64{1, 0, 0}
	check(table, short)
	table.Rows[filter.rows[2]] = []any{[]float64{99, 0, 0, 0}, 1}
	table.Version++
	check(table, args)
	filter = buildFilter()
	check(table, args)
	if _, warm := currentVecColumnCache(cacheKey, false); warm {
		t.Fatal("updated native authorized scan built a full vector column")
	}
	purgeRAGPreFilterCachesFor(name)
	if filter.vectorNorms.Load() != nil {
		t.Fatal("purged filter still holds a norm memo")
	}
	// Legacy JSON values in a native-declared column still use the shared
	// cache and retain exact results even if the direct scan reached the tail.
	table.Rows[filter.rows[len(filter.rows)-1]] = []any{"[1,0,0,0]", 1}
	table.Version++
	filter = buildFilter()
	check(table, args)
	if filter.vectorNorms.Load() != nil {
		t.Fatal("legacy fallback published a partial norm memo")
	}
	if _, warm := currentVecColumnCache(cacheKey, true); !warm {
		t.Fatal("legacy JSON vector did not warm the shared column")
	}
}

func TestRAGDirectVectorNormBudget(t *testing.T) {
	// Keep the row IDs and capacity identical. Only a scope eligible for
	// direct cosine scans should reserve storage for a vector norm memo.
	const count = 8192
	table := storage.NewTable("scope", nil, false)
	table.Rows = make([][]any, count*4)
	key := ragRowFilterCacheKey{table: table}
	allowed := make([]int, count)
	withNorms := ragRowFilterBytes(key, allowed)
	table.Rows = table.Rows[:len(table.Rows)-1]
	withoutNorms := ragRowFilterBytes(key, allowed)
	if withNorms < withoutNorms+count*8 {
		t.Fatalf("norm array missing from budget: %d vs %d", withNorms, withoutNorms)
	}
	if ragDirectVectorScope(count+1, 4*(count+1)) {
		t.Fatal("filter could retain more than 64 KiB of norms")
	}
}

func TestRAGCachedCosineBatches(t *testing.T) {
	const count, dims = 4103, 96
	table := storage.NewTable("mixed", []storage.Column{{Name: "v", Type: storage.VectorType}}, false)
	table.Rows = make([][]any, count*4)
	ids := make([]int, count)
	for i := range ids {
		ids[i] = 4*i + 1
		v := make([]float64, dims)
		switch i % 37 {
		case 0:
			continue
		case 1:
			v = v[:dims-1]
		case 2:
			// A zero vector has no cosine similarity.
		case 3:
			v[0], v[1] = math.MaxFloat64, math.MaxFloat64
		case 4:
			v[0] = math.SmallestNonzeroFloat64
		case 5:
			v[0] = math.NaN()
		case 6:
			v[0], v[1] = 1, float64(i%32)*0x1p-30
		default:
			v[0], v[1] = 1, float64(i%13-6)
		}
		table.Rows[ids[i]] = []any{v}
	}
	cache := buildVecColumnCache(table, 0, true)
	query := make([]float64, dims)
	opts := ragVecTableScanOptions{nativeOnly: true, needNorm: true, newNorms: make([]float64, count), query: query}
	// Reuse only the row norms across changes in query direction, scale and k.
	var distance vecDistanceFunc
	for _, tc := range []struct {
		x, y float64
		k    int
	}{
		{1, 0, 6}, {1, 0, 6}, {-1, 2, 1}, {1, -3, 512}, {1, 0, count},
		{0, 0, 6}, {1e-200, 0, 7}, {1e200, 1e200, 7},
	} {
		query[0], query[1] = tc.x, tc.y
		opts.queryNorm = vectorL2Norm(query)
		distance = buildVecDistanceFunc("cosine", query, opts.queryNorm)
		got, handled, err := ragVecTopKTableRows(t.Context(), table, 0, ids, dims, tc.k, distance, opts)
		if !handled || err != nil {
			t.Fatalf("direct cosine %+v: handled=%t, err=%v", tc, handled, err)
		}
		assertVecResultBits(t, got, referenceFilteredVectorScores(ids, dims, tc.k, cache, distance, true))
		if opts.newNorms != nil {
			opts.cachedNorms, opts.newNorms = opts.newNorms, nil
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := ragVecTopKTableRows(ctx, table, 0, ids, dims, 6, distance, opts); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled cosine scan: %v", err)
	}
}
