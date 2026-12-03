package engine

import (
	"context"
	"reflect"
	"testing"
	"testing/synctest"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func isolateIVFCacheBudget(t *testing.T, limit uint64) {
	t.Helper()
	vecIVFCacheMu.Lock()
	savedCache, savedBytes, savedLimit := vecIVFCache, vecIVFCacheBytes, vecIVFCacheMaxBytes
	vecIVFCache = make(map[vecIndexCacheKey]*vecIVFIndex)
	vecIVFCacheBytes, vecIVFCacheMaxBytes = 0, limit
	publishVecIVFCacheSnapshotLocked()
	vecIVFCacheMu.Unlock()
	t.Cleanup(func() {
		vecIVFCacheMu.Lock()
		vecIVFCache, vecIVFCacheBytes, vecIVFCacheMaxBytes = savedCache, savedBytes, savedLimit
		publishVecIVFCacheSnapshotLocked()
		vecIVFCacheMu.Unlock()
	})
}

func TestIVFCacheBudgetEvictionAndPurge(t *testing.T) {
	const tenant, name = "ivf-budget", "cache_docs"
	isolateIVFCacheBudget(t, vecIVFCacheDefaultBytes)
	buildTable := func(n int) *storage.Table {
		table := storage.NewTable(name, []storage.Column{{Name: "embedding", Type: storage.VectorType}}, false)
		for i := range n {
			table.Rows = append(table.Rows, []any{[]float64{float64(i % 11), float64(i % 13)}})
		}
		return table
	}
	a, b, oversized := buildTable(64), buildTable(64), buildTable(256)
	searchIndex := func(table *storage.Table) (*vecIVFIndex, []vecScoredRow) {
		t.Helper()
		cache := buildVecColumnCache(table, 0, false)
		idx, err := getVecIVFIndex(t.Context(), tenant, table, 0, "l2", 2, cache)
		if err != nil {
			t.Fatal(err)
		}
		hits, err := idx.search(t.Context(), []float64{1, 2}, 0, 8, cache)
		if err != nil || len(hits) != 8 {
			t.Fatalf("hits=%v err=%v", hits, err)
		}
		return idx, hits
	}
	first, want := searchIndex(a)
	vecIVFCacheMu.Lock()
	vecIVFCacheMaxBytes = first.cacheBytes
	vecIVFCacheMu.Unlock()
	next, _ := searchIndex(b)
	keyA := vecIndexCacheKey{source: a, tenant: tenant, table: name, metric: "l2"}
	keyB := vecIndexCacheKey{source: b, tenant: tenant, table: name, metric: "l2"}
	if snap := *vecIVFCacheSnapshot.Load(); len(snap) != 1 || snap[keyA] != nil || snap[keyB] != next {
		t.Fatalf("entries after byte pressure = %v", snap)
	}
	if vecIVFCacheBytes != next.cacheBytes {
		t.Fatalf("retained charge = %d, want %d", vecIVFCacheBytes, next.cacheBytes)
	}

	rejected, privateHits := searchIndex(oversized)
	built, err := buildVecIVFIndex(t.Context(), oversized, "l2", 2, buildVecColumnCache(oversized, 0, false))
	if err != nil {
		t.Fatal(err)
	}
	expected, err := built.search(t.Context(), []float64{1, 2}, 0, 8, buildVecColumnCache(oversized, 0, false))
	if err != nil || !reflect.DeepEqual(privateHits, expected) {
		t.Fatalf("private hits=%v want=%v err=%v", privateHits, expected, err)
	}
	if rejected.cacheBytes <= first.cacheBytes || (*vecIVFCacheSnapshot.Load())[keyB] != next {
		t.Fatal("oversized admission displaced the fitting index")
	}

	rebuilt, got := searchIndex(a)
	if rebuilt == first || !reflect.DeepEqual(got, want) {
		t.Fatalf("rebuilt hits=%v want=%v reused=%v", got, want, rebuilt == first)
	}
	purgeVectorCachesFor(tenant, name)
	vecIVFCacheMu.RLock()
	defer vecIVFCacheMu.RUnlock()
	if vecIVFCacheBytes != 0 || len(vecIVFCache) != 0 || len(*vecIVFCacheSnapshot.Load()) != 0 {
		t.Fatal("purge left an IVF charge or published index")
	}
}

func TestIVFCacheBudgetOversizeReplacement(t *testing.T) {
	const tenant, name = "ivf-budget", "mixed_vectors"
	isolateIVFCacheBudget(t, vecIVFCacheDefaultBytes)
	table := storage.NewTable(name, []storage.Column{{Name: "embedding", Type: storage.VectorType}}, false)
	table.Rows = [][]any{{[]float64{1, 2}}}
	for i := range 128 {
		table.Rows = append(table.Rows, []any{[]float64{float64(i % 13), 1, 2}})
	}
	cache := buildVecColumnCache(table, 0, false)
	get := func(dims int) *vecIVFIndex {
		t.Helper()
		idx, err := getVecIVFIndex(t.Context(), tenant, table, 0, "l2", dims, cache)
		if err != nil {
			t.Fatal(err)
		}
		return idx
	}
	small := get(2)
	vecIVFCacheMu.Lock()
	vecIVFCacheMaxBytes = small.cacheBytes
	vecIVFCacheMu.Unlock()
	if idx := get(3); idx.cacheBytes <= small.cacheBytes || get(2) != small {
		t.Fatal("oversized dimension displaced a usable index")
	}
	table.Rows[0] = []any{[]float64{5, 6}}
	table.Version++
	cache = buildVecColumnCache(table, 0, false)
	_ = get(3)
	if len(*vecIVFCacheSnapshot.Load()) != 0 || vecIVFCacheBytes != 0 {
		t.Fatal("oversized build left its obsolete predecessor cached")
	}
}

func TestIVFCacheBudgetSharesUnretainedBuild(t *testing.T) {
	isolateIVFCacheBudget(t, 0)
	synctest.Test(t, func(t *testing.T) {
		table := storage.NewTable("ivf_waiters", []storage.Column{{Name: "embedding", Type: storage.VectorType}}, false)
		table.Rows = [][]any{{[]float64{1, 2}}, {[]float64{2, 1}}}
		cache := buildVecColumnCache(table, 0, false)
		key := vecIndexCacheKey{source: table, tenant: "ivf-budget", table: table.Name, metric: "l2"}
		idx, err := buildVecIVFIndex(t.Context(), table, "l2", 2, cache)
		if err != nil {
			t.Fatal(err)
		}
		idx.cacheBytes = vecIVFIndexBytes(key, idx)
		call := &vecIVFBuildCall{done: make(chan struct{})}
		vecIVFCacheMu.Lock()
		vecIVFBuilds[key] = call
		vecIVFCacheMu.Unlock()

		results := make(chan *vecIVFIndex, 2)
		for range 2 {
			go func() {
				got, err := getVecIVFIndex(context.Background(), key.tenant, table, 0, key.metric, 2, cache)
				if err != nil {
					t.Errorf("waiter returned %v", err)
				}
				results <- got
			}()
		}
		synctest.Wait()
		vecIVFCacheMu.Lock()
		finishVecIVFBuildLocked(key, call, idx, &cache)
		vecIVFCacheMu.Unlock()
		for range 2 {
			if got := <-results; got != idx {
				t.Fatal("waiter rebuilt the completed private index")
			}
		}
		if len(*vecIVFCacheSnapshot.Load()) != 0 || vecIVFCacheBytes != 0 {
			t.Fatal("disabled cache retained the shared private result")
		}
	})
}
