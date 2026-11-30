package pager

import (
	"bytes"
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
