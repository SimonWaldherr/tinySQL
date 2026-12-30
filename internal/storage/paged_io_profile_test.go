package storage

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func buildIOProfileTable(t *testing.T, count int) string {
	t.Helper()
	dir := t.TempDir()
	w, err := OpenPagedArtifactBuilder(dir, 4<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	table := NewTable("items", []Column{{Name: "id", Type: IntType}, {Name: "data", Type: BlobType}}, false)
	if err := w.Backend().SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	rows := make([][]any, count)
	blob := bytes.Repeat([]byte{7}, 1024)
	for i := range rows {
		payload := bytes.Clone(blob)
		binary.LittleEndian.PutUint64(payload, uint64(i))
		rows[i] = []any{int64(i), payload}
	}
	if ok, err := w.AppendRowsFast("default", table.Name, rows); !ok || err != nil {
		t.Fatalf("append: %t %v", ok, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestPagedIOProfileStream(t *testing.T) {
	const count = 6000
	dir := buildIOProfileTable(t, count)
	scan := func(profile IOProfile) (int64, int64) {
		t.Helper()
		db, err := OpenDB(StorageConfig{Mode: ModePagedIndex, ReadOnly: true, Path: dir, MaxMemoryBytes: 2 << 20, IOProfile: profile})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		cursor, ok, err := db.OpenPagedTableCursor("default", "items")
		if !ok || err != nil {
			t.Fatalf("cursor: %t %v", ok, err)
		}
		mask := []bool{true, false}
		before := db.BackendStats()
		seen := 0
		for !cursor.Done() {
			batch, err := cursor.NextProjectedBatch(t.Context(), mask, 11)
			if err != nil || len(batch) > 11 {
				t.Fatalf("%q: batch size %d, error %v", profile, len(batch), err)
			}
			for _, row := range batch {
				if row[0] != float64(seen) || row[1] != nil {
					t.Fatalf("%q: row %d has id %v or unexpected payload", profile, seen, row[0])
				}
				seen++
			}
			if pins := db.BackendStats().PinnedPages; pins != 0 {
				t.Fatalf("stream retained %d pins", pins)
			}
		}
		after := db.BackendStats()
		if seen != count || after.LoadCount != 0 || cursor.window != nil {
			t.Fatalf("%q: visited %d, stats %+v", profile, seen, after)
		}
		return after.ReadCalls - before.ReadCalls, after.PageReads - before.PageReads
	}
	base, pages := scan(IOProfileDefault)
	for _, profile := range []IOProfile{IOProfileHDD, IOProfileSSD, IOProfileNVMe, IOProfileNetwork} {
		calls, read := scan(profile)
		if calls >= base/2 || read > pages+pages/10 {
			t.Fatalf("%q: %d requests over %d pages, baseline %d over %d", profile, calls, read, base, pages)
		}
		t.Logf("%q: %d requests over %d pages, baseline %d over %d", profile, calls, read, base, pages)
	}
}

func TestPagedIOProfileRowIDs(t *testing.T) {
	dir := buildIOProfileTable(t, 4096)
	db, err := OpenDB(StorageConfig{Mode: ModePagedIndex, ReadOnly: true, Path: dir, MaxMemoryBytes: 4 << 20, IOProfile: IOProfileNVMe})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	b := db.Backend().(*PagedIndexBackend)
	var ids [1024]int64
	for i := range ids {
		ids[i] = int64(100 + 2*i)
	}
	before := b.Stats()
	seen := 0
	err = b.ScanVectorColumn(t.Context(), "default", "items", 1, 256, VectorScanFilter{RowIDs: ids[:]}, func(id int, _ []float64, packed []byte, _ string) {
		if seen >= len(ids) || id != int(ids[seen]) || len(packed) != 1024 || binary.LittleEndian.Uint64(packed) != uint64(id) {
			t.Fatalf("unexpected vector at %d: id=%d size=%d", seen, id, len(packed))
		}
		seen++
	})
	if err != nil || seen != len(ids) {
		t.Fatalf("visited %d vectors: %v", seen, err)
	}
	after := b.Stats()
	if after.PinnedPages != 0 || after.ReadCalls-before.ReadCalls >= (after.PageReads-before.PageReads)/2 {
		t.Fatalf("expected batched reads, before=%+v after=%+v", before, after)
	}
	rows, err := b.ReadTableRows(t.Context(), "default", "items", ids[:])
	if err != nil || len(rows) != len(ids) {
		t.Fatalf("row fetch: %v", err)
	}
	// A repeated range fits the pager. Only branch pages encountered
	// inside a read window can still need a separate read.
	if stats := b.Stats(); stats.ReadCalls-after.ReadCalls > 2 || stats.CachedPages > stats.MaxCachePages {
		t.Fatalf("repeated range did not use spare cache frames: %+v -> %+v", after, stats)
	}
	// Verify ownership even when a later scan stops in the middle of a leaf.
	seen = 0
	err = b.VisitProjectedRows(t.Context(), "default", "items", ids[:], []bool{true, false}, func(id int, row []any) (bool, error) {
		if id != int(ids[seen]) || row[0] != float64(id) || row[1] != nil {
			t.Fatalf("wrong projection at %d", seen)
		}
		seen++
		return seen < 129, nil
	})
	if err != nil || seen != 129 || b.Stats().PinnedPages != 0 {
		t.Fatalf("stopped at %d: %v", seen, err)
	}
	for i, row := range rows {
		payload := row[1].([]byte)
		if row[0] != float64(ids[i]) || len(payload) != 1024 || binary.LittleEndian.Uint64(payload) != uint64(ids[i]) {
			t.Fatalf("bad row at %d", i)
		}
	}
}
