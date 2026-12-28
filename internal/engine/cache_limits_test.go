package engine

import (
	"math"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRetrievalCacheDefaults(t *testing.T) {
	defaults := []uint64{vecColumnCacheDefaultBytes, vecIVFCacheDefaultBytes, vecHNSWCacheDefaultBytes, ragFilteredANNDefaultBytes, ragContextIndexCacheDefaultBytes, ragRowFilterCacheDefaultBytes, ragFilteredFTSQueryCacheDefaultBytes, ftsPreparedQueryCacheDefaultBytes}
	for _, limit := range []int64{0, 1, 128 << 20, 192 << 20, 1 << 30, 4 << 30, math.MaxInt64} {
		var total uint64
		for _, size := range defaults {
			got := scaledCacheBytes(size, limit)
			if got > size || (limit >= 4<<30 && got != size) {
				t.Fatalf("limit %d: default %d became %d", limit, size, got)
			}
			total += got
		}
		if total > uint64(limit)/4 {
			t.Fatalf("limit %d: cache defaults total %d", limit, total)
		}
	}
	if got := scaledCacheBytes(vecColumnCacheDefaultBytes, 192<<20); got != 12<<20 {
		t.Fatalf("vector budget = %d", got)
	}
	const name = "TINYSQL_RAG_CACHE_VECTOR_COLUMN_BYTES"
	for _, tc := range []struct {
		value string
		want  uint64
	}{{"0", 0}, {"987654321", 987654321}, {"", 42}, {"invalid", 42}, {"-1", 42}} {
		t.Setenv(name, tc.value)
		if got := cacheByteLimit(name, 42); got != tc.want {
			t.Errorf("%q: got %d, want %d", tc.value, got, tc.want)
		}
	}
}

func TestGeoGridCacheBudget(t *testing.T) {
	geoGridCacheMu.Lock()
	old, oldBytes, oldLimit := geoGridCache, geoGridCacheBytes, geoGridCacheMaxBytes
	geoGridCache = make(map[geoIndexCacheKey]*geoGridIndex)
	geoGridCacheBytes, geoGridCacheMaxBytes = 0, math.MaxUint64
	geoGridCacheMu.Unlock()
	t.Cleanup(func() {
		geoGridCacheMu.Lock()
		geoGridCache, geoGridCacheBytes, geoGridCacheMaxBytes = old, oldBytes, oldLimit
		geoGridCacheMu.Unlock()
	})
	table := geoIndexTestTable(512)
	key := geoIndexCacheKey{tenant: "first", table: table.Name, colIdx: 1}
	get := func(tenant string, table *storage.Table) *geoGridIndex {
		t.Helper()
		idx, err := getGeoGridIndex(t.Context(), tenant, table, 1)
		if err != nil {
			t.Fatal(err)
		}
		return idx
	}
	first := get(key.tenant, table)
	if first.postingBytes == 0 || geoGridCacheBytes != first.cacheBytes || first.cacheBytes <= first.postingBytes {
		t.Fatal("missing grid or posting charge")
	}
	geoGridCacheMaxBytes = first.cacheBytes
	if got := get(key.tenant, table); got != first {
		t.Fatal("identical request missed cache")
	}
	// A bigger layer with the same name in another database cannot
	// displace the cached layer or reuse its candidates.
	large := geoIndexTestTable(2048)
	if got := get(key.tenant, large); got.table != large || got.validCount == 0 || geoGridCache[key] != first {
		t.Fatal("oversized grid displaced existing layer")
	}
	second := get("other", table)
	if len(geoGridCache) != 1 || geoGridCacheBytes != second.cacheBytes || geoGridCache[key] != nil {
		t.Fatal("byte limit did not evict prior layer")
	}
	table.Version++
	geoGridCacheMaxBytes = 0
	if got := get("other", table); got == second || got.version != table.Version || geoGridCacheBytes != 0 || len(geoGridCache) != 0 {
		t.Fatal("stale grid retained after version change")
	}
	geoGridCacheMaxBytes = first.cacheBytes
	get(key.tenant, table)
	purgeGeoGridCachesFor(key.tenant, table.Name)
	if geoGridCacheBytes != 0 || len(geoGridCache) != 0 {
		t.Fatal("purge did not release charge")
	}
}
