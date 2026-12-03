package engine

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestColdAuthorizedFTSMatchesSharedScoring(t *testing.T) {
	const tenant, name = "default", "cold_authorized_fts"
	table := storage.NewTable(name, []storage.Column{
		{Name: "body", Type: storage.TextType}, {Name: "summary", Type: storage.TextType},
	}, false)
	for range 2048 {
		table.Rows = append(table.Rows, []any{"hidden alias alpha alpha", "secret"})
	}
	table.Rows[0] = []any{"alpha beta", "gamma gamma"}
	table.Rows[9] = []any{"beta alpha", "gamma gamma"}
	table.Rows[17] = []any{"beta beta gamma", "alpha beta"}
	table.Rows[60] = []any{"alpha alpha alpine", "gamma"}
	table.Rows[213] = []any{"gamma", "alpha alpha"}
	table.Rows[1012] = []any{nil, nil}
	t.Cleanup(func() {
		purgeFTSCachesFor(tenant, name)
		purgeRAGPreFilterCachesFor(name)
	})
	filters := []*ragRowFilter{{rows: []int{0, 9, 17, 60, 1012}}, {rows: []int{17, 213}}}
	queries := []string{
		"alpha", "alpha OR beta OR hidden", "alpha AND beta", "alpha OR gamma AND NOT beta",
		"NOT alpha", "NOT absent", "alpha OR beta OR gamma OR alpine OR absent OR hidden OR secret OR omega",
		"alpha OR beta OR gamma OR alpine OR absent OR hidden OR secret OR omega OR delta",
		`"alpha beta"`, "al*", "a?pha", "hidden", "",
	}
	for _, cols := range [][]int{{0}, {0, 1}} {
		type request struct {
			filter *ragRowFilter
			query  string
			want   []ftsScored
		}
		var requests []request
		for _, filter := range filters {
			for _, query := range queries {
				// Use a small limit first. The cached result must cover a later
				// larger limit, including tied rows in physical order.
				first, err := ragFTSSearchCandidatesFiltered(t.Context(), tenant, table, query, 1, cols, filter)
				if err != nil {
					t.Fatal(err)
				}
				hits, err := ragFTSSearchCandidatesFiltered(t.Context(), tenant, table, query, 6, cols, filter)
				if err != nil || !reflect.DeepEqual(first, hits[:min(1, len(hits))]) {
					t.Fatalf("query %q: first=%v hits=%v err=%v", query, first, hits, err)
				}
				requests = append(requests, request{filter: filter, query: query, want: hits})
			}
		}
		key := ftsDocCacheKey{tenant: tenant, table: name, cols: ftsColsCacheKey(cols)}
		if _, warm := currentFTSDocCache(key, table); warm || table.FTSIndexes[key.cols] != nil {
			t.Fatalf("cold ACL query built the shared index for columns %v", cols)
		}
		getFTSDocCache(tenant, table, cols)
		for _, req := range requests {
			hits, err := ragFTSSearchCandidatesFiltered(t.Context(), tenant, table, req.query, 6, cols, req.filter)
			if err != nil || !reflect.DeepEqual(hits, req.want) {
				t.Fatalf("cols=%v query=%q allowed=%v: shared=%v cold=%v err=%v", cols, req.query, req.filter.rows, hits, req.want, err)
			}
		}
	}
	// Clearing only the process-local cache should still rehydrate a persisted
	// index for a cold, narrow query that has no cached private answer.
	index := table.FTSIndexes["0"]
	purgeFTSCachesFor(tenant, name)
	if _, err := ragFTSSearchCandidatesFiltered(t.Context(), tenant, table, "gamma", 6, []int{0}, filters[0]); err != nil {
		t.Fatal(err)
	}
	key := ftsDocCacheKey{tenant: tenant, table: name, cols: "0"}
	if _, warm := currentFTSDocCache(key, table); !warm || table.FTSIndexes["0"] != index {
		t.Fatal("existing persistent index was not rehydrated")
	}
}

func TestColdAuthorizedFTSMediumMatchesSharedScoring(t *testing.T) {
	const tenant, name = "default", "cold_authorized_fts_medium"
	table := storage.NewTable(name, []storage.Column{
		{Name: "body", Type: storage.TextType}, {Name: "summary", Type: storage.TextType},
	}, false)
	denied := []any{"hidden alpha alpha alpha", "secret"}
	for range 8192 {
		table.Rows = append(table.Rows, denied)
	}
	filter := &ragRowFilter{}
	docs := [][]any{{"alpha alpha beta", "gamma"}, {"alpha", "gamma"}, {"beta gamma", nil}, {nil, nil}}
	for i := range 384 {
		rowID := i * 16
		table.Rows[rowID] = docs[i%len(docs)]
		filter.rows = append(filter.rows, rowID)
	}
	t.Cleanup(func() {
		purgeFTSCachesFor(tenant, name)
		purgeRAGPreFilterCachesFor(name)
	})
	cols := []int{0, 1}
	colsKey := ftsColsCacheKey(cols)
	queries := []string{"alpha OR beta OR hidden", "(alpha OR beta) AND NOT hidden", "hidden"}
	for _, query := range queries {
		want := referenceAuthorizedFTS(t, table, filter, query, ragColdFTSLiteralMaxHits, cols)
		for _, k := range []int{6, ragColdFTSLiteralMaxHits} {
			got, err := ragFTSSearchCandidatesFiltered(t.Context(), tenant, table, query, k, cols, filter)
			if err != nil || !reflect.DeepEqual(got, want[:min(k, len(want))]) {
				t.Fatalf("query=%q k=%d: got=%v want=%v err=%v", query, k, got, want, err)
			}
		}
		cacheKey := ragFilteredFTSQueryCacheKey{table: table, version: table.Version, cols: colsKey, query: query, filter: filter}
		ragColdFTSCache.RLock()
		hits, cached := ragColdFTSCache.hits[cacheKey]
		ragColdFTSCache.RUnlock()
		if !cached || cap(hits) > ragColdFTSLiteralMaxHits {
			t.Fatalf("query=%q: cached=%v capacity=%d", query, cached, cap(hits))
		}
	}
	key := ftsDocCacheKey{tenant: tenant, table: name, cols: colsKey}
	if _, warm := currentFTSDocCache(key, table); warm || table.FTSIndexes[colsKey] != nil {
		t.Fatal("cold medium query built the shared index")
	}
	query := queries[0]
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ragFTSSearchCandidatesFiltered(ctx, tenant, table, query, 6, cols, filter); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled cached query: err=%v", err)
	}
	k := ragColdFTSLiteralMaxHits + 1
	want := referenceAuthorizedFTS(t, table, filter, query, k, cols)
	got, err := ragFTSSearchCandidatesFiltered(t.Context(), tenant, table, query, k, cols, filter)
	if err != nil || len(got) != k || !reflect.DeepEqual(got, want) {
		t.Fatalf("larger shared result: got=%v want=%v err=%v", got, want, err)
	}
	index := table.FTSIndexes[colsKey]
	if index == nil {
		t.Fatal("larger request did not build the shared index")
	}
	purgeFTSCachesFor(tenant, name)
	if _, err := ragFTSSearchCandidatesFiltered(t.Context(), tenant, table, "gamma", 6, cols, filter); err != nil {
		t.Fatal(err)
	}
	if _, warm := currentFTSDocCache(key, table); !warm || table.FTSIndexes[colsKey] != index {
		t.Fatal("existing medium persistent index was not rehydrated")
	}
}

func TestColdAuthorizedFTSMediumFallbacks(t *testing.T) {
	table := storage.NewTable("cold_authorized_fts_medium_fallbacks", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	row := []any{"alpha beta"}
	for range 1024 {
		table.Rows = append(table.Rows, row)
	}
	filter := &ragRowFilter{rows: make([]int, 64)}
	for i := range filter.rows {
		filter.rows[i] = i
	}
	reject := func(query string, k int) {
		t.Helper()
		if _, handled, err := ragColdFTSResults(t.Context(), table, "0", query, k, []int{0}, filter); handled || err != nil {
			t.Fatalf("query=%q k=%d: handled=%v err=%v", query, k, handled, err)
		}
	}
	reject(`"alpha beta"`, 6)
	reject("al*", 6)
	reject("alpha OR beta OR gamma OR delta OR epsilon OR zeta OR eta OR theta OR iota", 6)
	reject("alpha", ragColdFTSLiteralMaxHits+1)
	filter.rows = append(filter.rows, 64)
	reject("alpha", 6)
	filter.rows = filter.rows[:64]
	table.Rows[0] = []any{strings.Repeat("x", ragColdFTSMaxTextBytes+1)}
	reject("alpha", 6)
	largeRow := []any{strings.Repeat("x", ragColdFTSMaxTextBytes)}
	for i := range ragColdFTSLiteralMaxTextBytes/ragColdFTSMaxTextBytes + 1 {
		table.Rows[i] = largeRow
	}
	reject("alpha", 6)
}

func TestColdFTSLiteralTermLimit(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  bool
	}{
		{"alpha OR beta AND NOT gamma", true},
		{"alpha OR beta OR gamma OR delta OR epsilon OR zeta OR eta OR theta OR alpha", true},
		{"alpha OR beta OR gamma OR delta OR epsilon OR zeta OR eta OR theta OR iota", false},
		{"alpha OR NOT al*", false},
		{`alpha AND "beta gamma"`, false},
	} {
		termIDs := make(map[string]int32)
		if got := ragColdFTSLiteralTerms(ftsParseQuery(tc.query), termIDs); got != tc.want {
			t.Errorf("query %q: literal path = %t, want %t", tc.query, got, tc.want)
		}
	}
}

func TestColdAuthorizedFTSResultIdentity(t *testing.T) {
	const tenant, name = "default", "cold_authorized_fts_identity"
	makeTable := func() *storage.Table {
		table := storage.NewTable(name, []storage.Column{{Name: "body", Type: storage.TextType}}, false)
		for range 1024 {
			table.Rows = append(table.Rows, []any{"alpha"})
		}
		return table
	}
	table := makeTable()
	filter := &ragRowFilter{rows: []int{5}}
	cols := []int{0}
	t.Cleanup(func() { purgeRAGPreFilterCachesFor(name) })
	search := func(table *storage.Table, filter *ragRowFilter, want int) {
		t.Helper()
		hits, err := ragFTSSearchCandidatesFiltered(t.Context(), tenant, table, "alpha", 6, cols, filter)
		if err != nil || len(hits) != want || want > 0 && hits[0].rowIdx != filter.rows[0] {
			t.Fatalf("version=%d allowed=%v: hits=%v err=%v", table.Version, filter.rows, hits, err)
		}
	}
	search(table, filter, 1)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ragFTSSearchCandidatesFiltered(ctx, tenant, table, "alpha", 6, cols, filter); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled cached query: err=%v", err)
	}
	other := makeTable()
	other.Rows[5] = []any{"beta"}
	search(other, filter, 0)
	search(table, &ragRowFilter{rows: []int{6}}, 1)
	table.Rows[5] = []any{"beta"}
	table.Version++
	search(table, filter, 0)
	purgeRAGPreFilterCachesFor(name)
	ragColdFTSCache.RLock()
	defer ragColdFTSCache.RUnlock()
	for key := range ragColdFTSCache.hits {
		if key.table == table || key.table == other {
			t.Fatal("purged table still has private lexical results")
		}
	}
}
