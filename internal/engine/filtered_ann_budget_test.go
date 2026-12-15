package engine

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func isolateFilteredANNCache(t *testing.T, limit uint64) {
	t.Helper()
	ragFilteredANNCache.Lock()
	savedEntries, savedBuilds := ragFilteredANNCache.entries, ragFilteredANNCache.builds
	savedBytes, savedLimit := ragFilteredANNCache.bytes, ragFilteredANNCache.maxBytes
	ragFilteredANNCache.entries = make(map[ragFilteredANNKey]ragFilteredANNCacheEntry)
	ragFilteredANNCache.builds = make(map[ragFilteredANNKey]*ragFilteredANNBuildCall)
	ragFilteredANNCache.bytes, ragFilteredANNCache.maxBytes = 0, limit
	ragFilteredANNCache.Unlock()
	t.Cleanup(func() {
		ragFilteredANNCache.Lock()
		ragFilteredANNCache.entries, ragFilteredANNCache.builds = savedEntries, savedBuilds
		ragFilteredANNCache.bytes, ragFilteredANNCache.maxBytes = savedBytes, savedLimit
		ragFilteredANNCache.Unlock()
	})
}

func TestFilteredANNBudgetChargesOwnedAndBorrowedCapacity(t *testing.T) {
	table := storage.NewTable("ann_budget_vectors", []storage.Column{{Name: "embedding", Type: storage.VectorType}}, false)
	for id := range 64 {
		table.Rows = append(table.Rows, []any{[]float64{float64(id + 1), 1}})
	}
	filter := &ragRowFilter{rows: []int{0, 4, 8, 24}}
	key := ragFilteredANNKey{table: table, dims: 2, metric: "l2", filter: filter}
	source := vecSearchColumnCacheEntry{
		table: table, rows: len(table.Rows),
		segments: []vecColumnSegment{
			buildVecColumnSegment(table.Rows[:32], 0, false, 0),
			buildVecColumnSegment(table.Rows[32:], 0, false, 32),
		},
	}
	override := make([]float64, 2, 16)
	copy(override, table.Rows[4][0].([]float64))
	source.overrides = map[int]vecColumnOverride{4: {vector: override, valid: true}}

	warm, err := buildRAGFilteredANNIndex(t.Context(), table, "l2", 2, source, filter)
	if err != nil {
		t.Fatal(err)
	}
	wantBorrowed := uint64(cap(source.segments[0].data)+cap(override)) * 8
	if got := ragFilteredANNBytes(key, warm, source) - ragFilteredANNBytes(key, warm, vecSearchColumnCacheEntry{}); got != wantBorrowed {
		t.Fatalf("borrowed charge = %d, want %d for the selected segment and override", got, wantBorrowed)
	}
	cold, err := buildColdRAGFilteredANNIndex(t.Context(), "default", table, 0, "l2", 2, filter)
	if err != nil {
		t.Fatal(err)
	}
	owned := ragFilteredANNBytes(key, cold, vecSearchColumnCacheEntry{})
	segment := &cold.filteredCache.segments[0]
	packed := segment.data
	segment.data = nil
	if got := owned - ragFilteredANNBytes(key, cold, vecSearchColumnCacheEntry{}); got != uint64(cap(packed))*8 || got == 0 {
		t.Fatalf("owned charge = %d, want %d for the compact packed buffer", got, cap(packed)*8)
	}
}

func TestFilteredANNByteBudgetRetiresGenerationsAndEvicts(t *testing.T) {
	isolateFilteredANNCache(t, ragFilteredANNDefaultBytes)
	const tenant = "filtered-budget"
	a, cacheA, filterA := sparseFilteredANNFixture(64, 16, 2)
	b, cacheB, filterB := sparseFilteredANNFixture(64, 16, 2)
	lookup := func(table *storage.Table, cache vecSearchColumnCacheEntry, filter *ragRowFilter) *vecHNSWIndex {
		t.Helper()
		idx, err := getRAGFilteredANNIndex(t.Context(), tenant, table, 0, "l2", 2, filter, cache)
		if err != nil || idx == nil {
			t.Fatalf("filtered graph: %v", err)
		}
		return idx
	}
	old := lookup(a, cacheA, filterA)
	other := lookup(b, cacheB, filterB)
	otherKey := ragFilteredANNKey{tenant: tenant, table: b, version: b.Version, dims: 2, metric: "l2", filter: filterB}
	ragFilteredANNCache.Lock()
	otherCharge := ragFilteredANNCache.entries[otherKey].bytes
	limit := ragFilteredANNCache.bytes
	ragFilteredANNCache.maxBytes = limit
	ragFilteredANNCache.Unlock()

	// A new version retains a large UPDATE payload through its vector view.
	a.Version++
	cacheA.version = a.Version
	override := make([]float64, 2, limit/8+1)
	override[0] = 100
	cacheA.overrides[filterA.rows[0]] = vecColumnOverride{vector: override, valid: true}
	private := lookup(a, cacheA, filterA)
	if private == old || private.filteredCache.vector(0)[0] != 100 || old.filteredCache.vector(0)[0] == 100 {
		t.Fatal("oversized replacement failed to return its own graph")
	}
	ragFilteredANNCache.RLock()
	remaining, count := ragFilteredANNCache.entries[otherKey], len(ragFilteredANNCache.entries)
	bytes := ragFilteredANNCache.bytes
	ragFilteredANNCache.RUnlock()
	if count != 1 || remaining.idx != other || bytes != otherCharge {
		t.Fatal("oversized graph kept the obsolete version or disturbed the independent graph")
	}

	// Both compact builds fit independently, but the newer key must make room.
	c, cacheC, filterC := sparseFilteredANNFixture(64, 16, 2)
	ragFilteredANNCache.Lock()
	ragFilteredANNCache.maxBytes = limit - 1
	ragFilteredANNCache.Unlock()
	next := lookup(c, cacheC, filterC)
	nextKey := ragFilteredANNKey{tenant: tenant, table: c, version: c.Version, dims: 2, metric: "l2", filter: filterC}
	ragFilteredANNCache.Lock()
	record := ragFilteredANNCache.entries[nextKey]
	if len(ragFilteredANNCache.entries) != 1 || record.idx != next || ragFilteredANNCache.bytes != record.bytes {
		ragFilteredANNCache.Unlock()
		t.Fatal("cache failed to evict a graph under byte pressure")
	}
	putRAGFilteredANNEntryLocked(nextKey, record)
	bytes = ragFilteredANNCache.bytes
	ragFilteredANNCache.Unlock()
	if bytes != record.bytes {
		t.Fatal("replacing the same key charged it twice")
	}
	purgeRAGFilteredANNCachesFor(tenant, c.Name)
	ragFilteredANNCache.RLock()
	defer ragFilteredANNCache.RUnlock()
	if len(ragFilteredANNCache.entries) != 0 || ragFilteredANNCache.bytes != 0 {
		t.Fatal("purge left retained graphs or charge")
	}
}

type blockedFilteredANNBuild struct {
	context.Context
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (c *blockedFilteredANNBuild) Done() <-chan struct{} {
	c.once.Do(func() {
		close(c.started)
		<-c.release
	})
	return c.Context.Done()
}

func TestFilteredANNBudgetWaitersGetPrivateGraph(t *testing.T) {
	isolateFilteredANNCache(t, 0)
	synctest.Test(t, func(t *testing.T) {
		table, cache, filter := sparseFilteredANNFixture(64, 16, 2)
		ctx := &blockedFilteredANNBuild{Context: t.Context(), started: make(chan struct{}), release: make(chan struct{})}
		type result struct {
			idx *vecHNSWIndex
			err error
		}
		lookup := func(ctx context.Context, out chan<- result) {
			idx, err := getRAGFilteredANNIndex(ctx, "filtered-budget-wait", table, 0, "l2", 2, filter, cache)
			out <- result{idx, err}
		}
		results := make(chan result, 4)
		go lookup(ctx, results)
		<-ctx.started
		for i := 1; i < cap(results); i++ {
			go lookup(t.Context(), results)
		}
		cancelCtx, cancel := context.WithCancel(t.Context())
		cancelled := make(chan result, 1)
		go lookup(cancelCtx, cancelled)
		synctest.Wait()
		cancel()
		if got := <-cancelled; got.idx != nil || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("cancelled waiter got %v", got)
		}
		close(ctx.release)
		first := <-results
		if first.idx == nil || first.err != nil {
			t.Fatalf("private graph build: %v", first.err)
		}
		for i := 1; i < cap(results); i++ {
			if got := <-results; got.idx != first.idx || got.err != nil {
				t.Fatal("waiting caller did not receive the completed private graph")
			}
		}
		ragFilteredANNCache.RLock()
		defer ragFilteredANNCache.RUnlock()
		if len(ragFilteredANNCache.entries) != 0 || len(ragFilteredANNCache.builds) != 0 || ragFilteredANNCache.bytes != 0 {
			t.Fatal("private graph remained published or registered")
		}
	})
}
