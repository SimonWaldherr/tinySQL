package pager

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func rebuildTileFixture(rows int) *TableData {
	table := &TableData{
		Name:    "images",
		Columns: []ColumnInfo{{Name: "tile_id"}, {Name: "tile_data"}},
		Rows:    make([][]any, rows),
		Indexes: []IndexInfo{{Name: "images_id", Columns: []string{"tile_id"}, Unique: true, Entries: make([]IndexEntry, rows)}},
	}
	for i := range rows {
		payload := make([]byte, 1500+(i*997)%14000)
		for j := range payload {
			payload[j] = byte(i*29 + j*13)
		}
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, uint64(i))
		table.Rows[i] = []any{string(key), payload}
		table.Indexes[0].Entries[i] = IndexEntry{Key: key, RowIDs: []int{i}}
	}
	return table
}

func TestSaveTableRecoversFinalLeafImages(t *testing.T) {
	fixture := rebuildTileFixture(257)
	index := &fixture.Indexes[0]
	// Force several leaf splits in the secondary index as well as the table.
	for i := range index.Entries {
		entry := &index.Entries[i]
		entry.Key = append(entry.Key, bytes.Repeat([]byte{byte(i)}, 120)...)
		fixture.Rows[i][0] = string(entry.Key)
	}
	path := filepath.Join(t.TempDir(), "tiles.pages")
	pb, err := NewPageBackend(PageBackendConfig{Path: path, MaxCachePages: 16})
	if err != nil {
		t.Fatal(err)
	}
	p := pb.Pager()
	t.Cleanup(func() {
		_ = p.wal.Close()
		_ = p.file.Close()
	})
	if err := pb.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := pb.SaveTable("default", fixture); err != nil {
		t.Fatal(err)
	}
	records, err := ReadAllRecords(path + ".wal")
	if err != nil {
		t.Fatal(err)
	}
	leaves := make(map[PageID]bool)
	for _, record := range records {
		if record.Type == WALRecordPageImage && PageType(record.Data[0]) == PageTypeBTreeLeaf {
			if leaves[record.PageID] {
				t.Fatalf("rebuild logged multiple versions of leaf %d", record.PageID)
			}
			leaves[record.PageID] = true
		}
	}
	if len(leaves) < 4 {
		t.Fatalf("fixture logged only %d leaves", len(leaves))
	}
	// Lose the page cache without a final checkpoint. The committed table
	// and index must be recoverable from the unchanged page-image format.
	if err := p.wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.file.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := NewPageBackend(PageBackendConfig{Path: path, MaxCachePages: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	got, err := recovered.LoadTable("default", fixture.Name)
	if err != nil || got == nil || !reflect.DeepEqual(got.Rows, fixture.Rows) {
		t.Fatalf("recovered table differs, error=%v", err)
	}
	for i, entry := range index.Entries {
		rows, found, err := recovered.LookupIndexRows("default", fixture.Name, index.Name, entry.Key)
		if err != nil || !found || len(rows) != 1 || !reflect.DeepEqual(rows[0], fixture.Rows[i]) {
			t.Fatalf("recovered index row %d: found=%t rows=%d error=%v", i, found, len(rows), err)
		}
	}
}

func TestSaveTableUnorderedIndexRetainsLastEntry(t *testing.T) {
	fixture := rebuildTileFixture(4)
	index := &fixture.Indexes[0]
	entries := index.Entries
	duplicate := IndexEntry{Key: entries[3].Key, RowIDs: []int{1}}
	index.Entries = []IndexEntry{entries[3], entries[0], entries[2], duplicate}
	pb, err := NewPageBackend(PageBackendConfig{Path: filepath.Join(t.TempDir(), "tiles.pages")})
	if err != nil {
		t.Fatal(err)
	}
	defer pb.Close()
	if err := pb.SaveTable("default", fixture); err != nil {
		t.Fatal(err)
	}
	rows, found, err := pb.LookupIndexRows("default", fixture.Name, index.Name, duplicate.Key)
	if err != nil || !found || len(rows) != 1 || !reflect.DeepEqual(rows[0], fixture.Rows[1]) {
		t.Fatalf("unordered index lookup: found=%t rows=%d error=%v", found, len(rows), err)
	}
}

func TestSaveTableIndexPostingLengths(t *testing.T) {
	fixture := benchTableData("points", 1250)
	long := make([]int, 1200)
	for i := range long {
		long[i] = i
	}
	fixture.Indexes = []IndexInfo{{Name: "groups", Columns: []string{"id"}, Entries: []IndexEntry{
		{Key: []byte("a"), RowIDs: long},
		{Key: []byte("b"), RowIDs: []int{1200}},
		{Key: []byte("c"), RowIDs: []int{1201, 1202}},
	}}}
	pb, err := NewPageBackend(PageBackendConfig{Path: filepath.Join(t.TempDir(), "points.pages")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pb.Close() })
	if err := pb.SaveTable("default", fixture); err != nil {
		t.Fatal(err)
	}
	for _, entry := range fixture.Indexes[0].Entries {
		rows, found, err := pb.LookupIndexRows("default", fixture.Name, "groups", entry.Key)
		if err != nil || !found || len(rows) != len(entry.RowIDs) {
			t.Fatalf("posting %q: found=%t rows=%d error=%v", entry.Key, found, len(rows), err)
		}
		for i, rowID := range entry.RowIDs {
			if !reflect.DeepEqual(rows[i], fixture.Rows[rowID]) {
				t.Fatalf("posting %q row %d: got %v, want %v", entry.Key, i, rows[i], fixture.Rows[rowID])
			}
		}
	}
}

func TestPagePoolEvictionResumesAfterUnpinAndCheckpoint(t *testing.T) {
	pool := newPageBufferPool(2, false)
	pinned := &PageFrame{id: 1, pinned: 1}
	dirty := &PageFrame{id: 2}
	pool.put(pinned)
	pool.put(dirty)
	pool.markDirty(dirty)
	if pool.evictOne() != nil {
		t.Fatal("evicted a dirty or pinned frame")
	}
	pool.unpin(pinned.id)
	if pool.evictOne() != pinned || pool.evictOne() != nil {
		t.Fatal("unpin did not make exactly one frame evictable")
	}
	pool.markClean(dirty)
	if pool.evictOne() != dirty {
		t.Fatal("checkpoint did not make the clean frame evictable")
	}
}

func BenchmarkPageBackendSaveTileTable(b *testing.B) {
	benchmarkSaveTileTable(b, rebuildTileFixture(1536), WALVersion)
}

func BenchmarkPageBackendSaveLargeIndexedTable(b *testing.B) {
	const rowCount = 40_000
	fixture := &TableData{
		Name:    "points",
		Columns: []ColumnInfo{{Name: "id"}},
		Rows:    make([][]any, rowCount),
		Indexes: []IndexInfo{{Name: "points_id", Columns: []string{"id"}, Unique: true, Entries: make([]IndexEntry, rowCount)}},
	}
	for i := range fixture.Rows {
		fixture.Rows[i] = []any{int64(i)}
		fixture.Indexes[0].Entries[i] = IndexEntry{Key: RowKey(int64(i)), RowIDs: []int{i}}
	}
	pb := newBenchPageBackend(b)
	b.ReportAllocs()
	for b.Loop() {
		if err := pb.SaveTable("default", fixture); err != nil {
			b.Fatal(err)
		}
		if err := pb.Sync(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPageBackendSaveRandomTileTable(b *testing.B) {
	fixture := rebuildTileFixture(1536)
	random := rand.New(rand.NewSource(42))
	for _, row := range fixture.Rows {
		_, _ = random.Read(row[1].([]byte))
	}
	b.Run("legacy", func(b *testing.B) { benchmarkSaveTileTable(b, fixture, walVersionFullPages) })
	b.Run("compact", func(b *testing.B) { benchmarkSaveTileTable(b, fixture, WALVersion) })
}

func benchmarkSaveTileTable(b *testing.B, fixture *TableData, version uint32) {
	path := filepath.Join(b.TempDir(), "tiles.pages")
	var walSize, pageSize int64
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		if version != WALVersion {
			wal, err := OpenWALFile(path+".wal", DefaultPageSize)
			if err != nil {
				b.Fatal(err)
			}
			wal.version = version
			if err := wal.writeHeader(); err != nil {
				b.Fatal(err)
			}
			if err := wal.Close(); err != nil {
				b.Fatal(err)
			}
		}
		pb, err := NewPageBackend(PageBackendConfig{Path: path, MaxCacheBytes: 4 << 20})
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if err := pb.SaveTable("default", fixture); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		walInfo, err := os.Stat(path + ".wal")
		if err != nil {
			b.Fatal(err)
		}
		walSize = walInfo.Size()
		b.StartTimer()
		if err := pb.Sync(); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if err := pb.Close(); err != nil {
			b.Fatal(err)
		}
		pageInfo, err := os.Stat(path)
		if err != nil {
			b.Fatal(err)
		}
		pageSize = pageInfo.Size()
		if err := os.Remove(path); err != nil {
			b.Fatal(err)
		}
		if err := os.Remove(path + ".wal"); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(walSize), "wal-B")
	b.ReportMetric(float64(pageSize), "pager-B")
}
