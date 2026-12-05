package engine

import (
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestFTSPersistentIndexExtendsAppendOnlyAndRefreshesUpdatedRows(t *testing.T) {
	table := storage.NewTable("fts_persistent_incremental", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	table.Rows = [][]any{{"alpha beta"}, {"beta gamma"}}
	table.Version = 1

	first := getFTSDocCache("fts-persistent-test", table, []int{0})
	index := table.FTSIndexes["0"]
	if index == nil || index.BuiltRows != 2 || index.Version != table.Version {
		t.Fatalf("initial persistent index = %#v, want two indexed rows at version %d", index, table.Version)
	}
	if got := first.docFreq("beta"); got != 2 {
		t.Fatalf("initial beta document frequency = %d, want 2", got)
	}

	table.Rows = append(table.Rows, []any{"delta beta"})
	table.Version++
	table.MarkDirtyFrom(2) // pure append: StructVersion must remain stable
	second := getFTSDocCache("fts-persistent-test", table, []int{0})
	if table.FTSIndexes["0"] != index {
		t.Fatal("append-only refresh replaced the persistent index instead of extending it")
	}
	if index.BuiltRows != 3 || second.docFreq("beta") != 3 || second.docFreq("delta") != 1 {
		t.Fatalf("incremental index did not include appended row: built=%d beta=%d delta=%d",
			index.BuiltRows, second.docFreq("beta"), second.docFreq("delta"))
	}

	table.Rows[0][0] = "epsilon"
	table.Version++
	table.MarkRowUpdated(0)
	third := getFTSDocCache("fts-persistent-test", table, []int{0})
	if table.FTSIndexes["0"] != index {
		t.Fatal("in-place update replaced the persistent index instead of applying a row delta")
	}
	if third.docFreq("alpha") != 0 || third.docFreq("epsilon") != 1 {
		t.Fatalf("rebuilt index retained stale terms: alpha=%d epsilon=%d", third.docFreq("alpha"), third.docFreq("epsilon"))
	}
}

func TestFTSLazyBuildIsPersistedByClose(t *testing.T) {
	for _, mode := range []storage.StorageMode{storage.ModeDisk, storage.ModePagedIndex} {
		t.Run(mode.String(), func(t *testing.T) { testFTSLazyBuildIsPersistedByClose(t, mode) })
	}
}

func testFTSLazyBuildIsPersistedByClose(t *testing.T, mode storage.StorageMode) {
	path := filepath.Join(t.TempDir(), "db")
	config := storage.StorageConfig{Mode: mode, Path: path}
	db, err := storage.OpenDB(config)
	if err != nil {
		t.Fatal(err)
	}
	table := storage.NewTable("fts_close_persistence", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	const rows = 150
	for range rows {
		table.Rows = append(table.Rows, []any{"alpha beta"})
	}
	table.Version = 1
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	_ = getFTSDocCache("default", table, []int{0})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := storage.OpenDB(config)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	loaded, err := reopened.Get("default", table.Name)
	if err != nil {
		t.Fatal(err)
	}
	index := loaded.FTSIndexes["0"]
	if index == nil || index.Format != ftsDensePostingMetadataFormat || index.BuiltRows != rows ||
		len(index.PostingMetadata) != 2 || len(index.Postings["alpha"]) != rows {
		t.Fatalf("lazy FTS build was not persisted by Close: %#v", index)
	}
	if !ftsPersistentUsable(index, loaded) {
		t.Fatal("the reopened dense index failed validation")
	}
	checkPostingMetadata(t, ftsCacheFromPersistent(loaded, index))
}

func TestFTSCacheHydratesFromPersistentIndex(t *testing.T) {
	table := storage.NewTable("fts_persistent_hydrate", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	table.Rows = [][]any{{"alpha beta"}}
	table.Version = 7

	_ = getFTSDocCache("fts-hydrate-test", table, []int{0})
	persisted := table.FTSIndexes["0"]
	if persisted == nil {
		t.Fatal("FTS search did not create a persistent index")
	}

	// Goes through the helper rather than deleting from ftsDocCache directly:
	// getFTSDocCache serves warm hits from a lock-free snapshot, so a raw map
	// delete would leave that snapshot still holding the entry and the
	// rehydration this test exists to exercise would be skipped entirely.
	key := ftsDocCacheKey{tenant: "fts-hydrate-test", table: table.Name, cols: "0"}
	deleteFTSDocCacheEntry(key)

	hydrated := getFTSDocCache("fts-hydrate-test", table, []int{0})
	if hydrated.docFreq("alpha") != 1 || hydrated.docFreq("beta") != 1 {
		t.Fatalf("hydrated cache has wrong postings: alpha=%d beta=%d",
			hydrated.docFreq("alpha"), hydrated.docFreq("beta"))
	}
	if table.FTSIndexes["0"] != persisted {
		t.Fatal("hydration replaced an already-current persistent index")
	}
}
