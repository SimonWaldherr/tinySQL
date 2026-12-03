package engine

import (
	"fmt"
	"reflect"
	"testing"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRAGACLFilterBudgetSeparatesPrivateAndRetainedFTS(t *testing.T) {
	const tenant, name, query = "default", "acl_cache_budget", "alpha OR beta"
	table := storage.NewTable(name, []storage.Column{
		{Name: "body", Type: storage.TextType},
		{Name: "scope", Type: storage.IntType},
	}, false)
	for i := range 2048 {
		scope := min(i/8, 2)
		table.Rows = append(table.Rows, []any{"alpha beta", scope})
	}
	// Start with an empty primary cache so an earlier test cannot influence
	// the small limit used here. Its entries and charges are restored together.
	ragRowFilterCacheMu.Lock()
	savedFilters, savedBytes, savedLimit := ragRowFilterCache, ragRowFilterCacheBytes, ragRowFilterCacheMaxBytes
	ragRowFilterCache = make(map[ragRowFilterCacheKey]*ragRowFilter)
	ragRowFilterCacheBytes, ragRowFilterCacheMaxBytes = 0, 1024
	ragRowFilterCacheMu.Unlock()
	t.Cleanup(func() {
		purgeRAGPreFilterCachesFor(name)
		purgeFTSCachesFor(tenant, name)
		ragRowFilterCacheMu.Lock()
		ragRowFilterCache, ragRowFilterCacheBytes, ragRowFilterCacheMaxBytes = savedFilters, savedBytes, savedLimit
		ragRowFilterCacheMu.Unlock()
	})
	build := func(scope int) *ragRowFilter {
		t.Helper()
		filter, err := ragBuildRowFilterContext(t.Context(), tenant, table, &ragPreFilterOptions{Equals: map[string]any{"scope": scope}})
		if err != nil {
			t.Fatal(err)
		}
		return filter
	}
	allowed, oversized := build(0), build(2)
	if !allowed.mayRetain() || oversized.mayRetain() || build(0) != allowed || build(2) == oversized {
		t.Fatal("oversized filter displaced or entered the primary cache")
	}
	cols := []int{0}
	key := ragFilteredFTSQueryCacheKey{table: table, version: table.Version, cols: "0", query: query, filter: allowed}
	statsKey := ragFilteredFTSStatsCacheKey{table: table, version: table.Version, cols: "0", filter: allowed}
	search := func(filter *ragRowFilter) []ftsScored {
		t.Helper()
		hits, err := ragFTSSearchCandidatesFiltered(t.Context(), tenant, table, query, 4, cols, filter)
		if err != nil || len(hits) != 4 {
			t.Fatalf("filtered FTS got %v, err=%v", hits, err)
		}
		for i, hit := range hits {
			if hit.rowIdx != filter.rows[i] {
				t.Fatalf("filtered FTS returned row %d, want %d", hit.rowIdx, filter.rows[i])
			}
		}
		return hits
	}
	want := search(allowed)
	if _, ok := ragColdFTSCache.hits[key]; !ok {
		t.Fatal("small cold result was not retained")
	}
	getFTSDocCache(tenant, table, cols)
	if got := search(allowed); !reflect.DeepEqual(got, want) {
		t.Fatalf("warm scores differ: got %v, want %v", got, want)
	}
	if ragFilteredFTSQueryCache[key].bytes == 0 || ragFilteredFTSStatsCache[statsKey].numDocs != len(allowed.rows) {
		t.Fatal("warm plan and statistics were not retained")
	}
	search(oversized)
	privateKey, privateStats := key, statsKey
	privateKey.filter, privateStats.filter = oversized, oversized
	if _, ok := ragFilteredFTSQueryCache[privateKey]; ok || ragFilteredFTSStatsCache[privateStats].numDocs != 0 {
		t.Fatal("oversized filter was retained through a dependent cache")
	}
	var detached ragDetachedFilters
	ragRowFilterCacheMu.Lock()
	trimRAGRowFilterCacheLocked(0, 0, &detached)
	ragRowFilterCacheMu.Unlock()
	detached.purge()
	search(allowed)
	if _, ok := ragColdFTSCache.hits[key]; ok || ragFilteredFTSQueryCache[key].bytes != 0 || ragFilteredFTSStatsCache[statsKey].numDocs != 0 {
		t.Fatal("detached filter was retained or republished through a dependent cache")
	}
}

func BenchmarkRAGACLFilterRetention(b *testing.B) {
	const tenant, name = "default", "acl_retention"
	const scopes, perScope = 24, 768
	db := storage.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable(name, []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "body", Type: storage.TextType},
		{Name: "scope", Type: storage.IntType},
	}, false)
	for id := range scopes * perScope {
		table.Rows = append(table.Rows, []any{id, "alpha beta", id / perScope})
	}
	if err := db.Put(tenant, table); err != nil {
		b.Fatal(err)
	}
	if err := table.CreateSecondaryIndex("acl_scope", []string{"scope"}, false); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		purgeRAGPreFilterCachesFor(name)
		purgeFTSCachesFor(tenant, name)
	})
	getFTSDocCache(tenant, table, []int{1})
	var statements [scopes]Statement
	for scope := range statements {
		stmt, err := NewParser(fmt.Sprintf(`SELECT id FROM FTS_SEARCH_FILTERED('%s', 'alpha OR beta', 4,
			'{"pre_filter":{"equals":{"scope":%d}}}', 'body')`, name, scope)).ParseStatement()
		if err != nil {
			b.Fatal(err)
		}
		statements[scope] = stmt
	}
	search := func(b *testing.B, scope int) {
		b.Helper()
		result, err := Execute(b.Context(), db, tenant, statements[scope])
		if err != nil || len(result.Rows) != 4 {
			b.Fatalf("scope %d: %v, err=%v", scope, result, err)
		}
		for i, row := range result.Rows {
			if row["id"] != scope*perScope+i {
				b.Fatalf("scope %d: unexpected row %v", scope, row)
			}
		}
	}
	b.Run("sweep", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			purgeRAGPreFilterCachesFor(name)
			b.StartTimer()
			for scope := range statements {
				search(b, scope)
			}
		}
		var entries, rowBytes int
		ragRowFilterCacheMu.RLock()
		for key, filter := range ragRowFilterCache {
			if key.table == table {
				entries++
				rowBytes += cap(filter.rows) * int(unsafe.Sizeof(int(0)))
			}
		}
		ragRowFilterCacheMu.RUnlock()
		b.ReportMetric(float64(entries), "filters")
		b.ReportMetric(float64(rowBytes), "filter-row-B")
	})
	b.Run("warm", func(b *testing.B) {
		search(b, 0)
		b.ReportAllocs()
		for b.Loop() {
			search(b, 0)
		}
	})
}
