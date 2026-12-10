package pager

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCompactIntegerCorruptionStopsTableReads(t *testing.T) {
	backend, err := NewPageBackend(PageBackendConfig{
		Path: filepath.Join(t.TempDir(), "rows.pages"), CompactIntegerRows: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	data := &TableData{Name: "events", Columns: []ColumnInfo{{Name: "id"}}, Rows: [][]any{{1}, {2}}}
	if err := backend.SaveTable("default", data); err != nil {
		t.Fatal(err)
	}
	entry, err := backend.TableEntry("default", data.Name)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := backend.pager.BeginTx()
	if err != nil {
		t.Fatal(err)
	}
	tree := NewBTree(backend.pager, entry.RootPageID)
	// Replace the last row with a valid leaf record carrying a truncated varint.
	if err := tree.Insert(tx, RowKey(1), []byte{1, 0, tagCompactInt, 0x80}); err != nil {
		t.Fatal(err)
	}
	if err := backend.pager.CommitTx(tx); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.LoadTable("default", data.Name); err == nil || !strings.Contains(err.Error(), "compact integer") {
		t.Fatalf("table load accepted a corrupt row: %v", err)
	}
	if _, _, _, err := backend.ScanTableRowsBatch("default", data.Name, nil, 2); err == nil || !strings.Contains(err.Error(), "compact integer") {
		t.Fatalf("table cursor accepted a corrupt row: %v", err)
	}
}

func TestPackedArchiveOverflowTailRoundTrip(t *testing.T) {
	capacity := OverflowCapacity(DefaultPageSize)
	tests := []struct {
		size   int
		packed bool
	}{
		{3_000, false},
		{5_000, false},
		{capacity + 800, true},
		{capacity + 5_000, false},
		{3*capacity + 200, true},
	}
	path := filepath.Join(t.TempDir(), "overflow.pages")
	writer, err := NewPageBackend(PageBackendConfig{
		Path: path, CompactAppendRows: true, ArtifactBuild: true, MaxCachePages: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	if err := writer.SaveTable("default", &TableData{Name: "tiles", Columns: []ColumnInfo{{Name: "payload"}}}); err != nil {
		t.Fatal(err)
	}
	rows := make([][]any, len(tests))
	for i, tt := range tests {
		payload := make([]byte, tt.size)
		for j := range payload {
			payload[j] = byte(i + j*13)
		}
		rows[i] = []any{payload}
	}
	if _, err := writer.AppendRows("default", "tiles", rows, nil); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	reader, err := NewPageBackend(PageBackendConfig{Path: path, ReadOnly: true, MaxCachePages: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if reader.pager.Superblock().FeatureFlags&FeatureOverflowTail == 0 {
		t.Fatal("packed archive lacks the overflow-tail feature marker")
	}
	entry, err := reader.catalog.GetEntry("default", "tiles")
	if err != nil || entry == nil {
		t.Fatalf("read catalog: %v, %v", entry, err)
	}
	tree := NewBTree(reader.pager, entry.RootPageID)
	for i, tt := range tests {
		key := RowKey(int64(i))
		want := MarshalRow(rows[i], nil)
		leafID, buf, err := tree.findLeafPinned(key)
		if err != nil {
			t.Fatal(err)
		}
		leaf := WrapBTreePage(buf)
		slot, found := leaf.FindLeafEntry(key)
		if !found {
			reader.pager.UnpinPage(leafID)
			t.Fatalf("missing row %d", i)
		}
		tail, overflow, _, _ := leaf.leafValueAt(slot)
		packed := overflow && len(tail) > 0
		reader.pager.UnpinPage(leafID)
		if packed != tt.packed {
			t.Fatalf("value %d (%d bytes) packed = %t, want %t", i, len(want), packed, tt.packed)
		}
		got, found, err := tree.Get(key)
		if err != nil || !found || !bytes.Equal(got, want) {
			t.Fatalf("read row %d: found=%t err=%v, got %d bytes, want %d", i, found, err, len(got), len(want))
		}
		got[len(got)-1] ^= 0xff
		found, err = tree.GetValue(key, func(value []byte) error {
			if !bytes.Equal(value, want) {
				t.Errorf("borrowed read of row %d disagrees with source", i)
			}
			return nil
		})
		if err != nil || !found {
			t.Fatalf("borrow row %d: found=%t err=%v", i, found, err)
		}
	}

	var scratch overflowReadScratch
	next := 0
	err = tree.scanRangeWithScratch(nil, nil, nil, &scratch, func(key, value []byte, owned bool) bool {
		if next >= len(rows) || owned || !bytes.Equal(key, RowKey(int64(next))) ||
			!bytes.Equal(value, MarshalRow(rows[next], nil)) {
			t.Errorf("unexpected borrowed scan row %d", next)
			return false
		}
		next++
		return true
	})
	if err != nil || next != len(rows) {
		t.Fatalf("scan: read %d of %d rows: %v", next, len(rows), err)
	}
}

func TestCompactAppendRowsReopenWithDefaultReader(t *testing.T) {
	rows := make([][]any, 49)
	keys := make([][]byte, len(rows))
	for i := range rows {
		size := 3000
		if i == len(rows)-1 {
			size = 5000
		}
		rows[i] = []any{int64(i), bytes.Repeat([]byte{byte(i)}, size)}
		// Cross an index leaf boundary and exercise an unordered batch
		// between ordered ones.
		position := i
		if 7 <= i && i < 14 {
			position = 20 - i
		}
		keys[i] = append(RowKey(int64(position)), make([]byte, 256)...)
	}
	write := func(compact, artifactBuild bool) (string, int64) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "tiles.pages")
		pb, err := NewPageBackend(PageBackendConfig{Path: path, CompactAppendRows: compact, ArtifactBuild: artifactBuild, MaxCachePages: 16})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pb.Close() })
		if err := pb.SaveTable("default", &TableData{
			Name: "tiles", Columns: []ColumnInfo{{Name: "id"}, {Name: "payload"}},
			Indexes: []IndexInfo{{Name: "tile_id", Columns: []string{"id"}, Unique: true}},
		}); err != nil {
			t.Fatal(err)
		}
		for start := 0; start < len(rows); start += 7 {
			end := min(start+7, len(rows))
			first, err := pb.AppendRows("default", "tiles", rows[start:end], map[string][][]byte{"tile_id": keys[start:end]})
			if err != nil || first != int64(start) {
				t.Fatalf("append rows at %d: first=%d err=%v", start, first, err)
			}
			if pins := pb.Pager().CacheStats().PinnedPages; pins != 0 {
				t.Fatalf("append rows at %d left %d pages pinned", start, pins)
			}
		}
		if _, err := pb.AppendRows("default", "tiles", rows[:1], map[string][][]byte{"tile_id": keys[len(keys)-1:]}); err == nil || !strings.Contains(err.Error(), "duplicate key") {
			t.Fatalf("duplicate at the current maximum: %v", err)
		}
		if err := pb.Close(); err != nil {
			t.Fatal(err)
		}
		if artifactBuild {
			if _, err := os.Stat(path + ".wal"); !os.IsNotExist(err) {
				t.Fatalf("private builder left a WAL: %v", err)
			}
			if other, err := NewPageBackend(PageBackendConfig{Path: path, ArtifactBuild: true}); err == nil {
				_ = other.Close()
				t.Fatal("private builder reopened an existing database")
			} else if !errors.Is(err, os.ErrExist) {
				t.Fatalf("reopening with private builder: %v", err)
			}
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return path, info.Size()
	}
	_, standard := write(false, false)
	path, compact := write(true, true)
	if compact >= standard*3/4 {
		t.Fatalf("compact file = %d bytes, standard = %d bytes", compact, standard)
	}

	reader, err := NewPageBackend(PageBackendConfig{Path: path, ReadOnly: true, MaxCachePages: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if reader.pager.Superblock().FeatureFlags != 0 {
		t.Fatal("archive with only old-format records advertised a new feature")
	}
	got := 0
	err = reader.ScanTableRows("default", "tiles", func(row []any) bool {
		if got >= len(rows) || len(row) != 2 || row[0] != float64(got) {
			t.Errorf("unexpected row header at offset %d", got)
			return false
		}
		if payload, ok := row[1].([]byte); !ok || !bytes.Equal(payload, rows[got][1].([]byte)) {
			t.Errorf("unexpected payload at offset %d", got)
			return false
		}
		got++
		return true
	})
	if err != nil || got != len(rows) {
		t.Fatalf("row scan: got %d of %d rows, err=%v", got, len(rows), err)
	}
	for i, key := range keys {
		got, found, err := reader.LookupIndexRows("default", "tiles", "tile_id", key)
		if err != nil || !found || len(got) != 1 || len(got[0]) != 2 || got[0][0] != float64(i) {
			t.Fatalf("indexed row %d: found=%t rows=%d err=%v", i, found, len(got), err)
		}
		if payload, ok := got[0][1].([]byte); !ok || !bytes.Equal(payload, rows[i][1].([]byte)) {
			t.Fatalf("unexpected payload for indexed row %d", i)
		}
	}
}
