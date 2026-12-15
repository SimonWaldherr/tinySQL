package engine

import (
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRAGACLFilterEvictionReleasesContextAndANN(t *testing.T) {
	isolateFilteredANNCache(t, ragFilteredANNDefaultBytes)
	table := storage.NewTable("acl_neighbours", []storage.Column{
		{Name: "doc", Type: storage.TextType},
		{Name: "chunk", Type: storage.IntType},
		{Name: "embedding", Type: storage.VectorType},
	}, false)
	for i := range 12 {
		table.Rows = append(table.Rows, []any{"doc", i, []float64{float64(i), 1}})
	}
	const tenant = "acl-context-ann-budget"
	opts := &ragPreFilterOptions{Equals: map[string]any{"chunk": 2}}
	filter, err := ragBuildRowFilterContext(t.Context(), tenant, table, opts)
	if err != nil || filter == nil || !filter.mayRetain() {
		t.Fatalf("filter was not retained: %v", err)
	}
	filterKey, cacheable := ragRowFilterCacheKeyFor(table, opts)
	if !cacheable {
		t.Fatal("fixture filter is not cacheable")
	}
	t.Cleanup(func() {
		purgeRAGPreFilterCachesFor(table.Name)
		purgeRAGContextCachesFor(tenant, table.Name)
	})

	source := ragSourceFromTable(tenant, table)
	source.rowFilter = filter
	contextKey := ragContextCacheKey(source, "doc", "chunk")
	annKey := ragFilteredANNKey{tenant: tenant, table: table, version: table.Version, colIdx: 2, dims: 2, metric: "l2", filter: filter}
	get := func() ([]ragContextRow, []vecScoredRow) {
		t.Helper()
		neighbours := getRAGContextIndex(source, "doc", "chunk").find("doc", 2, 2, 2)
		graph, err := getRAGFilteredANNIndex(t.Context(), tenant, table, 2, "l2", 2, filter, vecSearchColumnCacheEntry{})
		if err != nil {
			t.Fatal(err)
		}
		hits, err := graph.searchFiltered(t.Context(), []float64{2, 1}, 0, 3, vecSearchColumnCacheEntry{}, filter)
		if err != nil {
			t.Fatal(err)
		}
		return neighbours, hits
	}
	assertRetained := func(want bool) {
		t.Helper()
		ragContextIndexCacheMu.RLock()
		_, contextCached := ragContextIndexCache[contextKey]
		ragContextIndexCacheMu.RUnlock()
		ragFilteredANNCache.RLock()
		_, annCached := ragFilteredANNCache.entries[annKey]
		charged := ragFilteredANNCache.bytes != 0
		ragFilteredANNCache.RUnlock()
		if contextCached != want || annCached != want || charged != want {
			t.Fatalf("context=%t ANN=%t charged=%t, want %t", contextCached, annCached, charged, want)
		}
	}
	wantNeighbours, wantHits := get()
	if len(wantNeighbours) != 1 || wantNeighbours[0].sourceRow != 2 || len(wantHits) != 1 || wantHits[0].rowIdx != 2 {
		t.Fatalf("unexpected authorised rows: %v and %v", wantNeighbours, wantHits)
	}
	assertRetained(true)
	var detached ragDetachedFilters
	ragRowFilterCacheMu.Lock()
	deleteRAGRowFilterLocked(filterKey, filter, &detached)
	ragRowFilterCacheMu.Unlock()
	detached.purge()
	assertRetained(false)
	neighbours, hits := get()
	if !reflect.DeepEqual(neighbours, wantNeighbours) || !reflect.DeepEqual(hits, wantHits) {
		t.Fatalf("detached filter changed exact results: %v and %v", neighbours, hits)
	}
	assertRetained(false)
}
