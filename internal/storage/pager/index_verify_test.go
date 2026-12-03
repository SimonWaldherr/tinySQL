package pager

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyUniqueIndexChecksExactRow(t *testing.T) {
	const count = 600
	rows := make([][]any, count)
	entries := make([]IndexEntry, count)
	for i := range rows {
		// Cross leaf boundaries in both directions during the physical scan.
		key := fmt.Sprintf("%04d", i/2)
		if i%2 != 0 {
			key = fmt.Sprintf("%04d", count-1-i/2)
		}
		payloadSize := 12
		if i%50 == 0 {
			payloadSize = 9_000 + i
		}
		rows[i] = []any{key, bytes.Repeat([]byte{byte(i)}, payloadSize)}
		entries[i] = IndexEntry{Key: []byte(key), RowIDs: []int{i}}
	}
	pb, err := NewPageBackend(PageBackendConfig{Path: filepath.Join(t.TempDir(), "verify.pages"), MaxCachePages: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pb.Close() })
	table := &TableData{Name: "tiles", Columns: []ColumnInfo{{Name: "key"}, {Name: "payload"}}, Rows: rows, Indexes: []IndexInfo{
		{Name: "by_key", Columns: []string{"key"}, Unique: true, Entries: entries},
	}}
	check := func() (int64, error) {
		if err := pb.SaveTable("default", table); err != nil {
			t.Fatal(err)
		}
		meta, err := pb.TableEntry("default", table.Name)
		if err != nil || meta == nil {
			t.Fatalf("table entry: %v, %v", meta, err)
		}
		observed := 0
		return pb.VerifyUniqueIndexByRoot(meta.RootPageID, meta.Indexes[0].RootPageID, "by_key", func(row []any) ([]byte, error) {
			if !bytes.Equal(row[1].([]byte), rows[observed][1].([]byte)) {
				return nil, fmt.Errorf("wrong payload for row %d", observed)
			}
			observed++
			return []byte(row[0].(string)), nil
		})
	}
	if rows, err := check(); rows != count || err != nil {
		t.Fatalf("valid index: rows=%d err=%v", rows, err)
	}
	i, j := count/2, count/2+1
	entries[i].RowIDs, entries[j].RowIDs = entries[j].RowIDs, entries[i].RowIDs
	if rows, err := check(); rows != int64(i) || err == nil || !strings.Contains(err.Error(), "wrong table row") {
		t.Fatalf("mismatched locators: rows=%d err=%v", rows, err)
	}
}

func TestIndexLookupsReleaseReusedLeaves(t *testing.T) {
	const count = 140
	path := filepath.Join(t.TempDir(), "range.pages")
	writer, err := NewPageBackend(PageBackendConfig{Path: path, ArtifactBuild: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	table := &TableData{Name: "tiles", Columns: []ColumnInfo{{Name: "key"}, {Name: "payload"}}}
	entries := make([]IndexEntry, count)
	want := make([][]byte, count)
	for id := range entries {
		n := id / 2
		if id%2 != 0 {
			n = count - 1 - n
		}
		key := fmt.Sprintf("%04d", n)
		size := 256
		if n%7 == 0 {
			size = 9_000 + n
		}
		payload := bytes.Repeat([]byte{byte(n)}, size)
		want[n] = payload
		table.Rows = append(table.Rows, []any{key, payload})
		entries[n] = IndexEntry{Key: []byte(key), RowIDs: []int{id}}
	}
	table.Indexes = []IndexInfo{{Name: "by_key", Columns: []string{"key"}, Unique: true, Entries: entries}}
	if err := writer.SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	reader, err := NewPageBackend(PageBackendConfig{Path: path, ReadOnly: true, MaxCachePages: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	meta, err := reader.TableEntry("default", table.Name)
	if err != nil || meta == nil {
		t.Fatalf("table entry: %v, %v", meta, err)
	}
	for _, limit := range []int{count, 1} {
		var got [][]byte
		err := reader.ScanIndexBorrowedRowsSeekingByRoot(meta.RootPageID, meta.Indexes[0].RootPageID, "by_key", nil, nil, nil, func(row []any) bool {
			got = append(got, row[1].([]byte))
			return len(got) < limit
		})
		if err != nil || len(got) != limit {
			t.Fatalf("scan limit %d: got %d rows, err=%v", limit, len(got), err)
		}
		for i, payload := range got {
			if !bytes.Equal(payload, want[i]) {
				t.Fatalf("wrong retained payload at key %d", i)
			}
		}
		stats := reader.Pager().CacheStats()
		if stats.PinnedPages != 0 || stats.TransientFrames != 0 {
			t.Fatalf("scan limit %d left page pins: %+v", limit, stats)
		}
	}
	t.Run("borrowed points", func(t *testing.T) {
		lookup := reader.NewSequentialUniqueIndexBytesLookup(meta.RootPageID, meta.Indexes[0].RootPageID, "by_key", 1, true)
		defer lookup.Close()
		for i := count - 1; i >= 0; i-- {
			key := []byte(fmt.Sprintf("%04d", i))
			found, err := lookup.Lookup(key, func(got []byte) error {
				if !bytes.Equal(got, want[i]) {
					return fmt.Errorf("wrong borrowed payload at key %d", i)
				}
				return nil
			})
			if !found || err != nil {
				t.Fatalf("lookup key %d: found=%v err=%v", i, found, err)
			}
		}
		stop := errors.New("stop")
		found, err := lookup.Lookup([]byte("0000"), func([]byte) error { return stop })
		if found || !errors.Is(err, stop) {
			t.Fatalf("visitor error: found=%v err=%v", found, err)
		}
		found, err = lookup.Lookup([]byte("missing"), func([]byte) error { return stop })
		if found || err != nil {
			t.Fatalf("missing lookup: found=%v err=%v", found, err)
		}
		lookup.Close()
		stats := reader.Pager().CacheStats()
		if stats.PinnedPages != 0 || stats.TransientFrames != 0 {
			t.Fatalf("released lookup left page pins: %+v", stats)
		}
	})
	t.Run("owned points", func(t *testing.T) {
		lookup := reader.NewSequentialUniqueIndexBytesLookup(meta.RootPageID, meta.Indexes[0].RootPageID, "by_key", 1, false)
		defer lookup.Close()
		for _, n := range []int{0, 1} { // Overflow and inline payloads.
			key := []byte(fmt.Sprintf("%04d", n))
			var payloads [][]byte
			for range 2 {
				found, err := lookup.Lookup(key, func(got []byte) error {
					payloads = append(payloads, got)
					return nil
				})
				if !found || err != nil {
					t.Fatalf("lookup key %d: found=%v err=%v", n, found, err)
				}
			}
			payloads[0][0] ^= 0xff
			if !bytes.Equal(payloads[1], want[n]) {
				t.Fatalf("repeated lookups share bytes for key %d", n)
			}
			found, err := reader.LookupUniqueIndexRowBytesColumnByRoot(meta.RootPageID, meta.Indexes[0].RootPageID, "by_key", key, 1, func(got []byte) error {
				if !bytes.Equal(got, want[n]) {
					return fmt.Errorf("lookup mutated page data for key %d", n)
				}
				return nil
			})
			if !found || err != nil {
				t.Fatalf("lookup key %d: found=%v err=%v", n, found, err)
			}
		}
		lookup.Close()
		stats := reader.Pager().CacheStats()
		if stats.PinnedPages != 0 || stats.TransientFrames != 0 {
			t.Fatalf("released lookup left page pins: %+v", stats)
		}
	})
}
