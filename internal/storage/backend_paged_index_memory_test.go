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
