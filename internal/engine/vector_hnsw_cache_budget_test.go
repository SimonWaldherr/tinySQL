package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func isolateHNSWCacheBudget(t *testing.T, limit uint64) {
	t.Helper()
	vecHNSWCacheMu.Lock()
	savedCache, savedBytes, savedLimit := vecHNSWCache, vecHNSWCacheBytes, vecHNSWCacheMaxBytes
	vecHNSWCache = make(map[vecIndexCacheKey]*vecHNSWIndex)
	vecHNSWCacheBytes, vecHNSWCacheMaxBytes = 0, limit
	vecHNSWCacheMu.Unlock()
	t.Cleanup(func() {
		vecHNSWCacheMu.Lock()
		vecHNSWCache, vecHNSWCacheBytes, vecHNSWCacheMaxBytes = savedCache, savedBytes, savedLimit
		vecHNSWCacheMu.Unlock()
	})
}

func TestHNSWCacheBudgetTracksUpdatesAndGrowth(t *testing.T) {
	isolateHNSWCacheBudget(t, vecHNSWCacheDefaultBytes)
	f := newHF(t, 256, "l2")
	idx, _ := f.warm()
	key := vecIndexCacheKey{source: f.table, tenant: "default", table: f.table.Name, colIdx: hfEmbedding, metric: f.metric}
	checkCharge := func(got *vecHNSWIndex) uint64 {
		t.Helper()
		var nested uint64
		for _, layers := range got.neighbors {
			nested += vecHNSWNodeBytes(layers)
		}
		if got != idx || got.topologyBytes != nested || got.packedTopology {
			t.Fatalf("standalone topology charge = %d, want %d", got.topologyBytes, nested)
		}
		charge := vecHNSWIndexBytes(key, got)
		if vecHNSWCacheBytes != charge || got.cacheBytes != charge {
			t.Fatalf("charge = %d for graph and %d for cache, want %d", got.cacheBytes, vecHNSWCacheBytes, charge)
		}
		return charge
	}
	before := checkCharge(idx)
	insert := func(id int) {
		f.exec(fmt.Sprintf("INSERT INTO hf VALUES (%d,10000,'%s')", id, retrievalVecLiteral(f.queries[0])))
	}
	insert(256)
	grown, _ := f.warm()
	after := checkCharge(grown)
	if after <= before {
		t.Fatal("append did not increase the retained charge")
	}
	f.deleteSources(1)
	shrunk, _ := f.warm()
	smaller := checkCharge(shrunk)
	if smaller >= after {
		t.Fatal("followed removal did not reduce the retained charge")
	}

	vecHNSWCacheMu.Lock()
	vecHNSWCacheMaxBytes = smaller
	vecHNSWCacheMu.Unlock()
	insert(257)
	private, cache := f.warm()
	if private != idx || f.cached() != nil || vecHNSWCacheBytes != 0 {
		t.Fatal("oversized extension failed to evict the grown graph")
	}
	want, err := private.search(t.Context(), f.queries[0], 0, 8, cache)
	if err != nil {
		t.Fatal(err)
	}
	vecHNSWCacheMu.Lock()
	vecHNSWCacheMaxBytes = 0
	vecHNSWCacheMu.Unlock()
	loaded, cache := f.warm()
	got, err := loaded.search(t.Context(), f.queries[0], 0, 8, cache)
	if err != nil || !reflect.DeepEqual(got, want) || loaded == private || !loaded.packedTopology {
		t.Fatalf("hydrated append replay hits=%v want=%v err=%v packed=%t", got, want, err, loaded.packedTopology)
	}
	var live uint64
	for _, layers := range loaded.neighbors {
		live += vecHNSWNodeBytes(layers)
	}
	if loaded.topologyBytes < live || f.cached() != nil {
		t.Fatal("packed graph undercharged live buffers or bypassed the zero limit")
	}
}

func TestHNSWCacheBudgetCoalescesOversizedHydration(t *testing.T) {
	isolateHNSWCacheBudget(t, vecHNSWCacheDefaultBytes)
	f := newHF(t, 128, "l2")
	fresh, cache := f.warm()
	want, err := fresh.search(t.Context(), f.queries[0], 0, 8, cache)
	if err != nil {
		t.Fatal(err)
	}
	purgeVectorCachesFor("default", f.table.Name)
	vecHNSWCacheMu.Lock()
	vecHNSWCacheMaxBytes = 0
	vecHNSWCacheMu.Unlock()

	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		var hydrations atomic.Int32
		savedHook := vecPersistentHNSWHydrateHook
		vecPersistentHNSWHydrateHook = func() {
			if hydrations.Add(1) == 1 {
				close(started)
			}
			<-release
		}
		defer func() { vecPersistentHNSWHydrateHook = savedHook }()
		read := func(ctx context.Context) (*vecHNSWIndex, error) {
			return getVecHNSWIndex(ctx, "default", f.table, hfEmbedding, f.metric, hfDims, cache)
		}
		results := make(chan *vecHNSWIndex, 2)
		run := func() {
			idx, err := read(context.Background())
			if err != nil {
				t.Errorf("hydration: %v", err)
			}
			results <- idx
		}
		go run()
		<-started
		go run()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		canceled := make(chan error, 1)
		go func() {
			_, err := read(ctx)
			canceled <- err
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-canceled:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("waiting request returned %v", err)
			}
		default:
			t.Error("waiting request did not cancel before hydration completed")
		}
		close(release)
		first, second := <-results, <-results
		if first == nil || first != second || first == fresh || hydrations.Load() != 1 {
			t.Fatal("compatible requests did not share the private hydration")
		}
		var packedBytes uint64
		for _, layers := range first.neighbors {
			packedBytes += vecHNSWNodeBytes(layers)
		}
		if !first.packedTopology || !first.trackTopology || first.topologyBytes != packedBytes {
			t.Fatalf("hydrated topology charge = %d, want %d", first.topologyBytes, packedBytes)
		}
		got, err := first.search(t.Context(), f.queries[0], 0, 8, cache)
		if err != nil || !reflect.DeepEqual(got, want) || f.cached() != nil || vecHNSWCacheBytes != 0 {
			t.Fatalf("private graph hits=%v want=%v err=%v", got, want, err)
		}
	})
}
