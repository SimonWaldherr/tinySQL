package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// The oracle builds a separate corpus from authorized rows, so it does not
// share the cached plan's candidates, term weights, or corpus statistics.
func referenceAuthorizedFTS(t *testing.T, table *storage.Table, filter *ragRowFilter, query string, k int, cols []int) []ftsScored {
	t.Helper()
	authorized := storage.NewTable("fts_plan_oracle", table.Cols, false)
	for _, row := range filter.rows {
		authorized.Rows = append(authorized.Rows, table.Rows[row])
	}
	hits, err := ftsSearchCandidates(t.Context(), "oracle", authorized, query, k, cols)
	if err != nil {
		t.Fatal(err)
	}
	for i := range hits {
		hits[i].rowIdx = filter.rows[hits[i].rowIdx]
	}
	return hits
}

func TestFilteredFTSPlanMatchesAuthorizedCorpus(t *testing.T) {
	table := storage.NewTable("fts_plan_scopes", []storage.Column{
		{Name: "body", Type: storage.TextType}, {Name: "summary", Type: storage.TextType},
	}, false)
	table.Rows = [][]any{
		{"alpha beta", "gamma gamma"}, {"beta beta gamma", "alpha beta"},
		{"alpha alpha alpha", "gamma"}, {"gamma", "alpha alpha"},
		{"beta", "beta gamma"}, {nil, nil},
	}
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	filters := []*ragRowFilter{{rows: []int{0, 1, 3, 5}}, {rows: []int{2, 4}}, {rows: []int{0}}, {rows: []int{5}}}
	queries := []string{"alpha", "alpha OR beta", "alpha AND beta", `"alpha beta"`, "NOT alpha", "al*", "absent", ""}
	check := func() {
		for _, filter := range filters {
			for _, cols := range [][]int{{0}, {1}, {0, 1}} {
				for _, query := range queries {
					want := referenceAuthorizedFTS(t, table, filter, query, 10, cols)
					// Reuse the same plan for different k values and then repeat the query.
					for _, k := range []int{10, 1, 10} {
						got, err := ragFTSSearchCandidatesFiltered(t.Context(), "default", table, query, k, cols, filter)
						if err != nil {
							t.Fatal(err)
						}
						expected := want
						if len(expected) > k {
							expected = expected[:k]
						}
						if !reflect.DeepEqual(got, expected) {
							t.Fatalf("version=%d rows=%v cols=%v query=%q k=%d: got=%v want=%v", table.Version, filter.rows, cols, query, k, got, expected)
						}
					}
				}
			}
		}
	}
	check()
	// Keep filter identities fixed: the version must invalidate bound weights,
	// dictionary IDs, and empty candidate lists after content changes.
	execSQL(t, db, `UPDATE fts_plan_scopes SET body = 'absent gamma gamma' WHERE body = 'alpha beta'`)
	execSQL(t, db, `UPDATE fts_plan_scopes SET summary = 'beta beta' WHERE body = 'gamma'`)
	var err error
	table, err = db.Get("default", "fts_plan_scopes")
	if err != nil {
		t.Fatal(err)
	}
	check()
	// Same name and version, different physical table (e.g. another tenant).
	other := storage.NewTable(table.Name, table.Cols, false)
	other.Version = table.Version
	other.Rows = [][]any{{"beta beta", "gamma"}, {"gamma", "beta"}, {"alpha", "gamma"}, {"alpha", "alpha"}, {"beta", "gamma"}, {nil, nil}}
	want := referenceAuthorizedFTS(t, other, filters[0], "alpha OR beta", 10, []int{0})
	got, err := ragFTSSearchCandidatesFiltered(t.Context(), "other", other, "alpha OR beta", 10, []int{0}, filters[0])
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("table isolation: got=%v want=%v err=%v", got, want, err)
	}
}

func setupFilteredFTSPlanCache(t *testing.T, tenant, table string) {
	t.Helper()
	limit := ragFilteredFTSQueryCacheMaxBytes
	ragFilteredFTSQueryCacheMaxBytes = ragFilteredFTSQueryCacheDefaultBytes
	t.Cleanup(func() {
		ragFilteredFTSQueryCacheMaxBytes = limit
		purgeRAGPreFilterCachesFor(table)
		purgeFTSCachesFor(tenant, table)
	})
}

func TestFilteredFTSRankedPrefix(t *testing.T) {
	const tenant, query = "default", "alpha"
	table := storage.NewTable("fts_prefix", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	filter := &ragRowFilter{}
	for i := range 256 {
		table.Rows = append(table.Rows, []any{query})
		if i%2 == 0 {
			filter.rows = append(filter.rows, i)
		}
	}
	key := ragFilteredFTSQueryCacheKey{table: table, version: table.Version, cols: "0", query: query, filter: filter}
	setupFilteredFTSPlanCache(t, tenant, table.Name)
	search := func(k int) []ftsScored {
		t.Helper()
		hits, err := ragFTSSearchCandidatesFiltered(t.Context(), tenant, table, query, k, []int{0}, filter)
		if err != nil || len(hits) != k || cap(hits) != k {
			t.Fatalf("k=%d: len=%d cap=%d err=%v", k, len(hits), cap(hits), err)
		}
		for i, hit := range hits {
			if hit.rowIdx != filter.rows[i] {
				t.Fatalf("k=%d: rank %d returned row %d", k, i, hit.rowIdx)
			}
		}
		return hits
	}
	search(4)
	initial, ok := key.lookup()
	if !ok || initial.hits != nil {
		t.Fatal("first search should retain just the plan")
	}
	base := ragFilteredFTSQueryCacheBytes
	const hitBytes = uint64(unsafe.Sizeof(ftsScored{}))
	ragFilteredFTSQueryCacheMaxBytes = base + 4*hitBytes
	first := search(4)
	search(8) // Too large for the remaining budget.
	if &search(2)[0] != &first[0] || ragFilteredFTSQueryCacheBytes != base+4*hitBytes {
		t.Fatal("larger request displaced the cached prefix or exceeded its budget")
	}
	ragFilteredFTSQueryCacheMaxBytes = ragFilteredFTSQueryCacheDefaultBytes
	larger := search(8)
	search(ragFilteredFTSMaxHits + 1)
	plan, _ := key.lookup()
	if &search(4)[0] != &larger[0] || len(plan.hits) != 8 || plan.bytes != initial.bytes+8*hitBytes || ragFilteredFTSQueryCacheBytes != base+8*hitBytes {
		t.Fatal("replacing the prefix must charge only its current backing array")
	}
	purgeRAGPreFilterCachesFor(table.Name)
	ragCacheFilteredFTSHits(key, plan.node, larger, 8)
	if _, ok := key.lookup(); ok || ragFilteredFTSQueryCacheBytes != base-initial.bytes {
		t.Fatal("a late result republished the plan or leaked its charge")
	}
}

func TestFilteredFTSRankedHitsAfterDocEviction(t *testing.T) {
	const tenant = "default"
	table := storage.NewTable("fts_evicted", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	table.Rows = [][]any{{"alpha"}, {"alpha"}, {"alpha"}}
	setupFilteredFTSPlanCache(t, tenant, table.Name)
	filter := &ragRowFilter{rows: []int{0, 2}}
	search := func(ctx context.Context) ([]ftsScored, error) {
		return ragFTSSearchCandidatesFiltered(ctx, tenant, table, "alpha", 1, []int{0}, filter)
	}
	for range 2 {
		if got, err := search(t.Context()); err != nil || len(got) != 1 || got[0].rowIdx != 0 {
			t.Fatalf("warm-up: hits=%v err=%v", got, err)
		}
	}
	docKey := ftsDocCacheKey{tenant: tenant, table: table.Name, cols: "0"}
	deleteFTSDocCacheEntry(docKey)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := search(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled cached search: %v", err)
	}
	if got, err := search(t.Context()); err != nil || len(got) != 1 || got[0].rowIdx != 0 {
		t.Fatalf("cached prefix: hits=%v err=%v", got, err)
	}
	if _, warm := currentFTSDocCache(docKey, table); warm {
		t.Fatal("reading ranked hits rehydrated the document cache")
	}
	table.Rows[0][0] = "beta"
	table.Version++
	table.MarkRowUpdated(0)
	if got, err := search(t.Context()); err != nil || len(got) != 1 || got[0].rowIdx != 2 {
		t.Fatalf("new table version: hits=%v err=%v", got, err)
	}
}

func TestFilteredFTSPlanConcurrentQueries(t *testing.T) {
	table := storage.NewTable("fts_plan_concurrent", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	for i := range 300 {
		table.Rows = append(table.Rows, []any{fmt.Sprintf("alpha beta term%d", i%7)})
	}
	filters := []*ragRowFilter{{rows: []int{0, 3, 9, 100, 200}}, {rows: []int{1, 7, 42, 250}}}
	queries := []string{"alpha OR term3", "beta AND term0"}
	// Warm only the shared document arena; goroutines still race to prepare
	// each authorization-specific plan on their first request.
	getFTSDocCache("default", table, []int{0})
	expected := make([][]ftsScored, len(filters))
	for i, filter := range filters {
		expected[i] = referenceAuthorizedFTS(t, table, filter, queries[i], 3, []int{0})
	}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pick := i % len(filters)
			for range 20 {
				got, err := ragFTSSearchCandidatesFiltered(t.Context(), "default", table, queries[pick], 3, []int{0}, filters[pick])
				if err != nil || !reflect.DeepEqual(got, expected[pick]) {
					t.Errorf("concurrent query: got=%v want=%v err=%v", got, expected[pick], err)
					return
				}
			}
		}()
	}
	wg.Wait()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ragFTSSearchCandidatesFiltered(ctx, "default", table, queries[0], 3, []int{0}, filters[0]); err == nil {
		t.Fatal("cached plan ignored cancellation")
	}
}

func TestFilteredFTSNarrowDisjunctionMatchesAuthorizedCorpus(t *testing.T) {
	table := storage.NewTable("fts_narrow_disjunction", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	for i := range 256 {
		body := "hidden alpha alpha alpha"
		if i%16 == 0 {
			body = "alpha"
		} else if i%16 == 1 {
			body = "beta beta"
		}
		table.Rows = append(table.Rows, []any{body})
	}
	t.Cleanup(func() {
		purgeFTSCachesFor("default", table.Name)
		purgeRAGPreFilterCachesFor(table.Name)
	})
	filters := []*ragRowFilter{{rows: []int{0, 17, 64, 81}}, {rows: []int{1, 16, 97, 112}}}
	for _, query := range []string{"alpha OR beta OR hidden", "hidden OR absent", "alpha OR alpha"} {
		for _, filter := range filters {
			want := referenceAuthorizedFTS(t, table, filter, query, 2, []int{0})
			for range 2 {
				got, err := ragFTSSearchCandidatesFiltered(t.Context(), "default", table, query, 2, []int{0}, filter)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("query %q allowed %v = %v/%v, want %v", query, filter.rows, got, err, want)
				}
			}
		}
		key := ftsPreparedQueryCacheKey{doc: ftsDocCacheKey{tenant: "default", table: table.Name, cols: "0"}, query: query}
		if snapshot := ftsPreparedQueryCacheSnapshot.Load(); snapshot != nil && (*snapshot)[key].table == table {
			t.Fatalf("narrow authorized query %q published a corpus-wide plan", query)
		}
	}
}

func TestFilteredFTSPostingRangeMatchesAuthorizedCorpus(t *testing.T) {
	table := storage.NewTable("fts_scoped_range", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	for i := range 1536 {
		text := "alpha"
		if i%3 == 0 {
			text += " beta beta"
		}
		if i < 291 || i >= 1111 || i == 721 {
			text = "alpha alpha beta hidden hidden hidden"
		}
		table.Rows = append(table.Rows, []any{text})
	}
	t.Cleanup(func() {
		purgeFTSCachesFor("default", table.Name)
		purgeRAGPreFilterCachesFor(table.Name)
	})
	// The range cuts through posting blocks. Excluding one interior row
	// must disable the range shortcut even though both endpoints stay put.
	getFTSDocCache("default", table, []int{0})
	for _, exclude := range []int{-1, 721} {
		filter := &ragRowFilter{}
		for i := 291; i < 1111; i++ {
			if i != exclude {
				filter.rows = append(filter.rows, i)
			}
		}
		for _, query := range []string{"alpha", "beta", "alpha OR beta OR hidden", "hidden OR missing"} {
			want := referenceAuthorizedFTS(t, table, filter, query, 1000, []int{0})
			for _, k := range []int{6, 1000} {
				got, err := ragFTSSearchCandidatesFiltered(t.Context(), "default", table, query, k, []int{0}, filter)
				if err != nil || !reflect.DeepEqual(got, want[:min(k, len(want))]) {
					t.Fatalf("exclude=%d query=%q k=%d: got %d hits, want %d with identical scores, err=%v",
						exclude, query, k, len(got), min(k, len(want)), err)
				}
			}
			key := ftsPreparedQueryCacheKey{doc: ftsDocCacheKey{tenant: "default", table: table.Name, cols: "0"}, query: query}
			if (*ftsPreparedQueryCacheSnapshot.Load())[key].table == table {
				t.Fatalf("filtered query %q published a corpus-wide plan", query)
			}
		}
	}
}

func BenchmarkRAGFTSFilteredBranch(b *testing.B) {
	db := ragBenchCorpus(b)
	b.Cleanup(func() { _ = db.Close() })
	table, err := db.Get("default", "rag_chunks")
	if err != nil {
		b.Fatal(err)
	}
	if err := table.CreateSecondaryIndex("fts_plan_document_type", []string{"document_type"}, false); err != nil {
		b.Fatal(err)
	}
	runRAGBench(b, db, `SELECT chunk_id, _fts_score FROM FTS_SEARCH_FILTERED('rag_chunks',
 'term7 OR term23 OR term180 OR needle42',24,
 '{"pre_filter":{"equals":{"document_type":"guide"}}}','search_text')`, 24)
}

// Measure an authorized SQL query whose corpus index and options are warm,
// but whose corpus-bound and scoped text plans have not yet been prepared.
func BenchmarkRAGFilteredFTSColdPlan(b *testing.B) {
	const corpusRows = 8192
	for _, allowed := range []int{32, 512} {
		b.Run(fmt.Sprintf("allowed=%d", allowed), func(b *testing.B) {
			db := storage.NewDB()
			b.Cleanup(func() { _ = db.Close() })
			table := storage.NewTable("fts_cold_acl", []storage.Column{
				{Name: "id", Type: storage.IntType},
				{Name: "body", Type: storage.TextType},
				{Name: "region", Type: storage.IntType},
			}, false)
			b.Cleanup(func() {
				purgeFTSCachesFor("default", table.Name)
				purgeRAGPreFilterCachesFor(table.Name)
			})
			terms := [...]string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
			for i := range corpusRows {
				region := 0
				if i%(corpusRows/allowed) == 0 {
					region = 1
				}
				table.Rows = append(table.Rows, []any{i, terms[i%len(terms)], region})
			}
			if err := db.Put("default", table); err != nil {
				b.Fatal(err)
			}
			// Both scopes fit the small cold-corpus shortcut, which caches
			// ranked hits without building a shared index or a query plan.
			getFTSDocCache("default", table, []int{1})
			const query = "alpha OR beta OR gamma"
			const options = `{"pre_filter":{"equals":{"region":1}}}`
			stmt := mustParse(`SELECT id, _fts_score FROM FTS_SEARCH_FILTERED('fts_cold_acl', '` + query + `', 16, '` + options + `', 'body')`)
			opts, err := ragParseSearchOptions(options)
			if err != nil {
				b.Fatal(err)
			}
			filter, err := ragBuildRowFilter(table, opts.PreFilter)
			if err != nil {
				b.Fatal(err)
			}
			key := ragFilteredFTSQueryCacheKey{table: table, version: table.Version, cols: "1", query: query, filter: filter}
			if _, err := Execute(b.Context(), db, "default", stmt); err != nil {
				b.Fatal(err)
			}
			if _, ok := ragFilteredFTSQueryCache[key]; !ok {
				b.Fatal("warm-up did not prepare a filtered FTS plan")
			}
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				purgeFTSPreparedQueryCachesFor("default", table.Name)
				ragFilteredFTSQueryCacheMu.Lock()
				deleteRAGFilteredFTSQueryLocked(key, ragFilteredFTSQueryCache[key])
				ragFilteredFTSQueryCacheMu.Unlock()
				b.StartTimer()
				result, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(result.Rows) != 16 {
					b.Fatalf("cold filtered plan returned %v/%v", result, err)
				}
			}
		})
	}
}

func BenchmarkFTSSingleTermQuery(b *testing.B) {
	for _, n := range []int{64, 4096} {
		b.Run(fmt.Sprintf("rows%d", n), func(b *testing.B) {
			table := storage.NewTable("fts_single_term_bench", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
			for i := range n {
				table.Rows = append(table.Rows, []any{fmt.Sprintf("needle term%d", i%11)})
			}
			if _, err := ftsSearchCandidates(b.Context(), "default", table, "needle", 10, []int{0}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				hits, err := ftsSearchCandidates(b.Context(), "default", table, "needle", 10, []int{0})
				if err != nil || len(hits) != 10 {
					b.Fatalf("hits=%d err=%v", len(hits), err)
				}
			}
		})
	}
}
