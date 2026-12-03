package engine

import (
	"reflect"
	"strconv"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestFTSPreparedQueryCacheRetentionLimits(t *testing.T) {
	const tenant, name = "default", "prepared_fts_budget"
	const (
		smallQuery = "needle OR absent0"
		nextQuery  = "needle OR absent1"
		largeQuery = "alpha OR beta OR absent0"
		otherQuery = "unrelated"
	)
	ftsPreparedQueryCacheMu.Lock()
	savedEntries, savedSnapshot := ftsPreparedQueryCache, ftsPreparedQueryCacheSnapshot.Load()
	savedBytes, savedLimit := ftsPreparedQueryCacheBytes, ftsPreparedQueryCacheMaxBytes
	ftsPreparedQueryCache = make(map[ftsPreparedQueryCacheKey]ftsPreparedQueryCacheEntry)
	ftsPreparedQueryCacheBytes = 0
	ftsPreparedQueryCacheMaxBytes = ftsPreparedQueryCacheDefaultBytes
	publishFTSPreparedQueryCacheSnapshotLocked()
	ftsPreparedQueryCacheMu.Unlock()
	t.Cleanup(func() {
		ftsPreparedQueryCacheMu.Lock()
		ftsPreparedQueryCache = savedEntries
		ftsPreparedQueryCacheBytes, ftsPreparedQueryCacheMaxBytes = savedBytes, savedLimit
		ftsPreparedQueryCacheSnapshot.Store(savedSnapshot)
		ftsPreparedQueryCacheMu.Unlock()
	})
	setLimit := func(bytes uint64) {
		ftsPreparedQueryCacheMu.Lock()
		ftsPreparedQueryCacheMaxBytes = bytes
		ftsPreparedQueryCacheMu.Unlock()
	}

	db := storage.NewDB()
	t.Cleanup(func() {
		purgeFTSCachesFor(tenant, name)
		_ = db.Close()
	})
	table := storage.NewTable(name, []storage.Column{{Name: "id", Type: storage.IntType}, {Name: "body", Type: storage.TextType}}, false)
	table.Rows = make([][]any, 512)
	documents := [...]string{"alpha document", "beta document", "other document", "other document"}
	for i := range table.Rows {
		table.Rows[i] = []any{i, documents[i%len(documents)]}
	}
	table.Rows[len(table.Rows)-1][1] = "needle document"
	if err := db.Put(tenant, table); err != nil {
		t.Fatal(err)
	}
	search := func(query string) []Row {
		return execSQL(t, db, `SELECT id, _fts_rank, _fts_score FROM FTS_SEARCH('prepared_fts_budget','`+query+`',5,'body')`).Rows
	}
	planKey := func(query string) ftsPreparedQueryCacheKey {
		return ftsPreparedQueryCacheKey{doc: ftsDocCacheKey{tenant: tenant, table: name, cols: "1"}, query: query}
	}
	if got := search(smallQuery); len(got) != 1 || got[0]["id"] != len(table.Rows)-1 {
		t.Fatalf("unexpected small result: %v", got)
	}
	wantLarge := search(largeQuery)
	before := ftsPreparedQueryCacheSnapshot.Load()
	smallEntry, largeEntry := (*before)[planKey(smallQuery)], (*before)[planKey(largeQuery)]
	if len(wantLarge) != 5 || smallEntry.bytes == 0 || largeEntry.bytes <= smallEntry.bytes || len(largeEntry.candidates.rows) != len(table.Rows)/2 {
		t.Fatal("fixture did not produce both a small and a large plan")
	}

	purgeFTSPreparedQueryCachesFor(tenant, name)
	setLimit(smallEntry.bytes)
	search(smallQuery)
	warm := ftsPreparedQueryCacheSnapshot.Load()
	for range 2 {
		if got := search(largeQuery); !reflect.DeepEqual(got, wantLarge) {
			t.Fatalf("private plan returned %v, want %v", got, wantLarge)
		}
		if ftsPreparedQueryCacheSnapshot.Load() != warm || len(*warm) != 1 || (*warm)[planKey(smallQuery)].node == nil {
			t.Fatal("oversized plan replaced the warm cache snapshot")
		}
	}

	search(nextQuery)
	next := ftsPreparedQueryCacheSnapshot.Load()
	if len(*next) != 1 || (*next)[planKey(nextQuery)].node == nil || (*next)[planKey(smallQuery)].node != nil {
		t.Fatal("admission did not evict the earlier plan under the byte limit")
	}
	purgeFTSPreparedQueryCachesFor(tenant, name)
	ftsPreparedQueryCacheMu.RLock()
	remainingBytes := ftsPreparedQueryCacheBytes
	ftsPreparedQueryCacheMu.RUnlock()
	if remainingBytes != 0 || len(*ftsPreparedQueryCacheSnapshot.Load()) != 0 {
		t.Fatal("purge did not release all charge and drop the published plans")
	}

	setLimit(0)
	empty := ftsPreparedQueryCacheSnapshot.Load()
	if got := search(largeQuery); !reflect.DeepEqual(got, wantLarge) || ftsPreparedQueryCacheSnapshot.Load() != empty {
		t.Fatal("zero budget changed the query result or published a plan")
	}

	setLimit(ftsPreparedQueryCacheDefaultBytes)
	search(smallQuery)
	search(otherQuery)
	prior := ftsPreparedQueryCacheSnapshot.Load()
	otherEntry := (*prior)[planKey(otherQuery)]
	setLimit(smallEntry.bytes + otherEntry.bytes)
	execSQL(t, db, `UPDATE prepared_fts_budget SET body='needle document' WHERE id < 255`)
	if ftsPreparedQueryCacheSnapshot.Load() != prior || (*prior)[planKey(smallQuery)].version == table.Version {
		t.Fatal("fixture did not leave an obsolete plan after updating the table")
	}
	if got := search(smallQuery); len(got) != 5 {
		t.Fatalf("obsolete plan hid new matches: %v", got)
	}
	after := ftsPreparedQueryCacheSnapshot.Load()
	ftsPreparedQueryCacheMu.RLock()
	remainingBytes = ftsPreparedQueryCacheBytes
	ftsPreparedQueryCacheMu.RUnlock()
	if len(*after) != 1 || (*after)[planKey(smallQuery)].node != nil || (*after)[planKey(otherQuery)].node != otherEntry.node ||
		remainingBytes != otherEntry.bytes {
		t.Fatal("oversized replacement did not retire only the obsolete plan at its key")
	}

	otherDB := storage.NewDB()
	t.Cleanup(func() { _ = otherDB.Close() })
	otherTable := storage.NewTable(name, table.Cols, false)
	otherTable.Rows = [][]any{{0, "needle document"}, {1, "other document"}}
	if err := otherDB.Put(tenant, otherTable); err != nil {
		t.Fatal(err)
	}
	cache := getFTSDocCache(tenant, otherTable, []int{1})
	prepareFTSQueryKeyed(tenant, otherTable, "1", smallQuery, cache)
	foreign := ftsPreparedQueryCacheSnapshot.Load()
	if (*foreign)[planKey(smallQuery)].table != otherTable {
		t.Fatal("fixture did not publish the same key from another database")
	}
	if got := search(smallQuery); len(got) != 5 || ftsPreparedQueryCacheSnapshot.Load() != foreign {
		t.Fatal("oversized plan displaced the other database's valid plan")
	}

	setLimit(ftsPreparedQueryCacheDefaultBytes)
	for i := 0; i <= ftsPreparedQueryCacheMaxEntries; i++ {
		search("needle OR absent" + strconv.Itoa(i))
	}
	if got := len(*ftsPreparedQueryCacheSnapshot.Load()); got != ftsPreparedQueryCacheMaxEntries {
		t.Fatalf("cache retained %d entries at the %d-entry limit", got, ftsPreparedQueryCacheMaxEntries)
	}
}
