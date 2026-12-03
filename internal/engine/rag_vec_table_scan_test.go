package engine

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRAGMediumFilteredVectorSearch(t *testing.T) {
	const tenant, name = "default", "rag_medium_exact_vector"
	cols := []storage.Column{
		{Name: "embedding", Type: storage.VectorType},
		{Name: "scope", Type: storage.IntType},
	}
	table := storage.NewTable(name, cols, false)
	for i := range 2048 {
		v := []float64{1, 0, 0, 0}
		if i%16 == 1 {
			v = []float64{1, float64(i%7 - 3), 0.25, 0}
		}
		table.Rows = append(table.Rows, []any{v, i % 16})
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
		t.Fatal("medium authorized scan built a full vector column")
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
	if _, warm := currentVecColumnCache(cacheKey, true); !warm {
		t.Fatal("legacy JSON vector did not warm the shared column")
	}
}
