package storage

import (
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage/pager"
)

func TestPagedIndexBackendSplitsMemoryBudgetAcrossCaches(t *testing.T) {
	const budget = 8 << 20
	pageBudget, poolBudget := splitPagedIndexMemoryBudget(budget)
	pageCacheBudget := (pageBudget / pager.DefaultPageSize) * pager.DefaultPageSize
	if total := pageCacheBudget + poolBudget; total > budget {
		t.Fatalf("paged backend cache budgets exceed limit: page=%d pool=%d total=%d limit=%d", pageBudget, poolBudget, total, budget)
	}
	if pageBudget <= poolBudget {
		t.Fatalf("pager should receive the larger serving budget: page=%d pool=%d", pageBudget, poolBudget)
	}
}

func TestPagedIndexBackendUsesStoredPageSizeForCacheBudget(t *testing.T) {
	dir := t.TempDir()
	writer, err := pager.NewPageBackend(pager.PageBackendConfig{
		Path: filepath.Join(dir, pagedIndexFilename), PageSize: 16 << 10, ArtifactBuild: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		budget, limit int64
		pages         int
	}{{64 << 10, 64 << 10, 3}, {16 << 10, 24 << 10, 1}} {
		reader, err := NewPagedIndexBackend(dir, tt.budget, true)
		if err != nil {
			t.Fatal(err)
		}
		stats := reader.Stats()
		if err := reader.Close(); err != nil {
			t.Fatal(err)
		}
		if stats.MaxCachePages != tt.pages || stats.MemoryLimitBytes != tt.limit {
			t.Errorf("budget %d: cache %d pages and limit %d bytes, want %d pages and %d bytes",
				tt.budget, stats.MaxCachePages, stats.MemoryLimitBytes, tt.pages, tt.limit)
		}
	}
}

func TestPagedArtifactBuilderLimitsRetainedPageCache(t *testing.T) {
	for _, tt := range []struct {
		budget, expectedCache int64
		artifactPageSize      int
	}{
		{64 << 20, 8 << 20, pager.DefaultPageSize},
		{64 << 20, 8 << 20, pager.MinPageSize},
		{4 << 20, 3 << 20, pager.DefaultPageSize},
		{64 << 20, 48 << 20, 0},
	} {
		backend, err := newPagedIndexBackend(StorageConfig{Path: t.TempDir(), MaxMemoryBytes: tt.budget}, tt.artifactPageSize)
		if err != nil {
			t.Fatal(err)
		}
		stats := backend.Stats()
		pageSize := backend.page.Pager().PageSize()
		if err := backend.Close(); err != nil {
			t.Fatal(err)
		}
		wantPageSize := tt.artifactPageSize
		if wantPageSize == 0 {
			wantPageSize = pager.DefaultPageSize
		}
		if pageSize != wantPageSize {
			t.Errorf("page size = %d, want %d", pageSize, wantPageSize)
		}
		if cacheBytes := int64(stats.MaxCachePages) * int64(pageSize); cacheBytes != tt.expectedCache {
			t.Errorf("page size %d at %d bytes budget: page cache %d, want %d", pageSize, tt.budget, cacheBytes, tt.expectedCache)
		}
	}
}

func TestPagedIndexLocatorCatalogLifetime(t *testing.T) {
	b, err := NewPagedIndexBackend(t.TempDir(), 2<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	save := func(tenant, value string) {
		t.Helper()
		table := NewTable("items", []Column{{Name: "id", Type: IntType}, {Name: "value", Type: TextType}}, false)
		table.Rows = [][]any{{1, value}}
		if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
			t.Fatal(err)
		}
		if err := b.SaveTable(tenant, table); err != nil {
			t.Fatal(err)
		}
	}
	lookup := func(tenant, want string) *PagedIndexLocator {
		t.Helper()
		locator, ok, err := b.LocateIndex(tenant, "items", "BY_ID")
		if err != nil || !ok {
			t.Fatalf("locate %s: %v, %v", tenant, ok, err)
		}
		row, ok, err := locator.LookupUniqueRow(CanonicalIndexKey([]any{1}))
		if err != nil || !ok || len(row) != 2 || row[1] != want {
			t.Fatalf("lookup %s: %v, %v, %v", tenant, row, ok, err)
		}
		return locator
	}
	save("first", "one")
	save("second", "two")
	first := lookup("first", "one")
	second := lookup("second", "two")
	save("first", "changed")
	if first == lookup("first", "changed") || second != lookup("second", "two") {
		t.Fatal("saving one table should invalidate only its own locators")
	}
}
