package engine

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRAGSearchOptionsCachePreservesExactFilterIdentity(t *testing.T) {
	const first = `{"candidate_k":4,"pre_filter":{"equals":{"tenant":9007199254740993,"tag":"allowed"}}}`
	const reordered = `{"pre_filter":{"equals":{"tag":"allowed","tenant":9007199254740993}},"candidate_k":8}`
	const distinct = `{"candidate_k":4,"pre_filter":{"equals":{"tenant":9007199254740992,"tag":"allowed"}}}`
	parse := func(raw string) ragSearchOptions {
		t.Helper()
		opts, err := ragParseSearchOptions(raw)
		if err != nil {
			t.Fatal(err)
		}
		return opts
	}
	before := parse(first)
	if got := before.PreFilter.Equals["tenant"]; got != json.Number("9007199254740993") {
		t.Fatalf("cached ACL number = %v (%T)", got, got)
	}
	before.CandidateK = 99
	again := parse(first)
	if again.CandidateK != 4 || again.PreFilter != before.PreFilter || again.PreFilter.cacheSpec.canonical == "" {
		t.Fatalf("same JSON did not reuse the original parse: %+v", again)
	}
	uncached := parse(strings.Repeat(" ", ragOptionsCacheMaxBytes) + first)
	if uncached.PreFilter == again.PreFilter || uncached.PreFilter.cacheSpec.canonical != "" {
		t.Fatal("oversized options were retained")
	}

	table := storage.NewTable("acl_options_cache", nil, false)
	key, ok := ragRowFilterCacheKeyFor(table, again.PreFilter)
	if !ok {
		t.Fatal("cached filter is not keyable")
	}
	for _, same := range []ragSearchOptions{uncached, parse(reordered)} {
		if got, ok := ragRowFilterCacheKeyFor(table, same.PreFilter); !ok || got != key {
			t.Fatalf("equivalent filters produced different keys: %v and %v", key, got)
		}
	}
	if got, _ := ragRowFilterCacheKeyFor(table, parse(distinct).PreFilter); got == key {
		t.Fatal("adjacent 64-bit ACL values shared a key")
	}
	table.Version++
	if got, _ := ragRowFilterCacheKeyFor(table, again.PreFilter); got == key {
		t.Fatal("filter key reused an old version")
	}
}

func TestRAGSearchOptionsCacheBoundsAndValidation(t *testing.T) {
	const invalid = `{"pre_filter":{"allowed_row_ids":null,"equals":{"option_cache_acl":7}}}`
	for range 2 {
		if _, err := ragParseSearchOptions(invalid); err == nil {
			t.Fatal("explicit null ACL was accepted")
		}
	}
	ragOptionsCache.RLock()
	_, retained := ragOptionsCache.entries[invalid]
	ragOptionsCache.RUnlock()
	if retained {
		t.Fatal("invalid options were retained")
	}
	for i := 1; i <= ragOptionsCacheMaxEntries+2; i++ {
		if opts, err := ragParseSearchOptions(fmt.Sprintf(`{"candidate_k":%d}`, i)); err != nil || opts.CandidateK != i {
			t.Fatalf("options = %+v, error = %v", opts, err)
		}
	}
	ragOptionsCache.RLock()
	defer ragOptionsCache.RUnlock()
	if len(ragOptionsCache.entries) > ragOptionsCacheMaxEntries {
		t.Fatalf("exceeded entry cap: %d", len(ragOptionsCache.entries))
	}
}
