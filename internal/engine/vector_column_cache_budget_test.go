package engine

import (
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func isolateVecColumnCacheForBudgetTest(t *testing.T, limit uint64) {
	t.Helper()
	vecSearchColumnCacheMu.Lock()
	savedEntries, savedSnapshot := vecSearchColumnCache, vecSearchColumnCacheSnapshot.Load()
	savedBytes, savedLimit := vecSearchColumnCacheBytes, vecSearchColumnCacheMaxBytes
	vecSearchColumnCache = make(map[vecSearchColumnCacheKey]vecColumnCacheRecord)
	vecSearchColumnCacheBytes, vecSearchColumnCacheMaxBytes = 0, limit
	publishVecSearchColumnCacheSnapshotLocked()
	vecSearchColumnCacheMu.Unlock()
	t.Cleanup(func() {
		vecSearchColumnCacheMu.Lock()
		vecSearchColumnCache = savedEntries
		vecSearchColumnCacheBytes, vecSearchColumnCacheMaxBytes = savedBytes, savedLimit
		vecSearchColumnCacheSnapshot.Store(savedSnapshot)
		vecSearchColumnCacheMu.Unlock()
	})
}

func TestVecColumnCacheByteBudget(t *testing.T) {
	const tenant = "default"
	newTable := func(name string, rows int) *storage.Table {
		table := storage.NewTable(name, []storage.Column{{Name: "id", Type: storage.IntType}, {Name: "embedding", Type: storage.VectorType}}, false)
		for i := 1; i <= rows; i++ {
			table.Rows = append(table.Rows, []any{i, []float64{float64(i), 0}})
		}
		return table
	}
	a, b, large := newTable("column_budget_a", 2), newTable("column_budget_b", 2), newTable("column_budget_large", 32)
	key := func(table *storage.Table) vecSearchColumnCacheKey {
		return vecSearchColumnCacheKey{source: table, tenant: tenant, table: table.Name, colIdx: 1}
	}
	limit := vecColumnCacheBytes(key(a), buildVecColumnCache(a, 1, false))
	isolateVecColumnCacheForBudgetTest(t, limit)

	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	for _, table := range []*storage.Table{a, b, large} {
		if err := db.Put(tenant, table); err != nil {
			t.Fatal(err)
		}
	}
	search := func(table *storage.Table, query, metric string, wantID int) {
		t.Helper()
		result := execSQL(t, db, fmt.Sprintf(`SELECT id FROM VEC_SEARCH('%s','embedding','%s',1,'%s','flat')`, table.Name, query, metric))
		if len(result.Rows) != 1 || result.Rows[0]["id"] != wantID {
			t.Fatalf("unexpected result for %s: %v", table.Name, result.Rows)
		}
	}

	search(a, "[1,0]", "l2", 1)
	warm := vecSearchColumnCacheSnapshot.Load()
	vecSearchColumnCacheMu.RLock()
	charged := vecSearchColumnCacheBytes
	vecSearchColumnCacheMu.RUnlock()
	if len(*warm) != 1 || (*warm)[key(a)].table != a || charged != limit {
		t.Fatal("first column did not fill the budget")
	}
	search(a, "[1,0]", "cosine", 1)
	search(large, "[1,0]", "l2", 1)
	if vecSearchColumnCacheSnapshot.Load() != warm || (*warm)[key(a)].normsReady {
		t.Fatal("an oversized private column displaced a valid cached column")
	}

	search(b, "[1,0]", "l2", 1)
	second := vecSearchColumnCacheSnapshot.Load()
	if len(*second) != 1 || (*second)[key(a)].table != nil || (*second)[key(b)].table != b {
		t.Fatal("the second column did not evict the earlier one")
	}
	execSQL(t, db, `INSERT INTO column_budget_b VALUES (0,'[0,0]')`)
	search(b, "[0,0]", "l2", 0)
	if empty := vecSearchColumnCacheSnapshot.Load(); len(*empty) != 0 {
		t.Fatal("an oversized replacement left its obsolete column published")
	}
	search(a, "[1,0]", "l2", 1)
	purgeVectorCachesFor(tenant, a.Name)
	vecSearchColumnCacheMu.RLock()
	remaining := vecSearchColumnCacheBytes
	vecSearchColumnCacheMu.RUnlock()
	if remaining != 0 || len(*vecSearchColumnCacheSnapshot.Load()) != 0 {
		t.Fatal("purge left retained charge or a published column")
	}
}

func TestVecColumnCacheWaitersReusePrivateBuild(t *testing.T) {
	for _, requiresNorms := range []bool{false, true} {
		t.Run(fmt.Sprint(requiresNorms), func(t *testing.T) {
			isolateVecColumnCacheForBudgetTest(t, 0)
			synctest.Test(t, func(t *testing.T) {
				table := storage.NewTable("private_column_build", []storage.Column{{Name: "embedding", Type: storage.VectorType}}, false)
				table.Rows = [][]any{{[]float64{3, 4}}}
				key := vecSearchColumnCacheKey{source: table, tenant: "default", table: table.Name, colIdx: 0}
				entry := buildVecColumnCache(table, 0, false)
				bytes := vecColumnCacheBytes(key, entry)
				call := &vecColumnBuildCall{done: make(chan struct{})}
				vecSearchColumnCacheMu.Lock()
				vecSearchColumnBuilds[key] = call
				vecSearchColumnCacheMu.Unlock()

				done := make(chan vecSearchColumnCacheEntry, 4)
				for range cap(done) {
					go func() { done <- getVecColumnCache(key.tenant, table, 0, requiresNorms) }()
				}
				synctest.Wait()
				vecSearchColumnCacheMu.Lock()
				finishVecColumnBuildLocked(key, call, entry, bytes)
				vecSearchColumnCacheMu.Unlock()
				for range cap(done) {
					got := <-done
					if requiresNorms {
						if !got.normsReady || got.normAt(0) != 5 || got.shape == entry.shape {
							t.Fatal("norms request reused a column built without norms")
						}
					} else if got.shape != entry.shape || &got.vector(0)[0] != &entry.vector(0)[0] {
						t.Fatal("waiting request rebuilt the completed private column")
					}
				}
				if len(*vecSearchColumnCacheSnapshot.Load()) != 0 {
					t.Fatal("a completed build was published with a zero budget")
				}
			})
		})
	}
}
