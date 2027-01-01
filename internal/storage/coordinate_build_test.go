package storage

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
)

func TestPagedCoordinateBatches(t *testing.T) {
	for _, artifact := range []bool{false, true} {
		t.Run(fmt.Sprintf("artifact=%t", artifact), func(t *testing.T) {
			cfg := StorageConfig{Mode: ModePagedIndex, Path: t.TempDir(), MaxMemoryBytes: 2 << 20}
			var db *DB
			var err error
			if artifact {
				db, err = OpenPagedArtifactBuilder(cfg.Path, cfg.MaxMemoryBytes, 0)
			} else {
				db, err = OpenDB(cfg)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			table := NewTable("cells", []Column{
				{Name: "x", Type: IntType}, {Name: "y", Type: IntType}, {Name: "label", Type: TextType},
			}, false)
			for name, columns := range map[string][]string{"xy": {"x", "y"}, "labels": {"label"}} {
				if err := table.CreateSecondaryIndex(name, columns, true); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Backend().SaveTable("default", table); err != nil {
				t.Fatal(err)
			}
			add := func(rows [][]any, duplicate bool) {
				t.Helper()
				ok, err := db.AppendRowsFast("default", table.Name, rows)
				if !ok || (err != nil) != duplicate || duplicate && !strings.Contains(err.Error(), "duplicate key") {
					t.Fatalf("append duplicate=%t: handled=%t err=%v", duplicate, ok, err)
				}
			}
			// Reverse key order on the second index, with a large text key
			// to force growth after several other keys have been encoded.
			const n = 1024
			label := func(x, y int) string {
				if y == 400 {
					return fmt.Sprintf("%d-%s", x, strings.Repeat("x", 700))
				}
				return fmt.Sprintf("%d-%04d", x, n-y)
			}
			for _, x := range []int{1, 3, 2} {
				rows := make([][]any, n)
				for i := range rows {
					y := i * 73 % n
					rows[i] = []any{x, y, label(x, y)}
				}
				add(rows, false)
			}
			add([][]any{{4, 2, "new"}, {4, 1, "other"}, {4, 2, "again"}}, true)
			add([][]any{{4, 1, "new"}, {2, 2, "other"}}, true)
			add([][]any{{4, 1, "new"}, {4, 2, label(2, 7)}}, true)
			add([][]any{{4, 1, "new"}}, false)
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			cfg.ReadOnly = true
			reader, err := OpenDB(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			backend := reader.Backend().(*PagedIndexBackend)
			if count, err := backend.TableRowCount("default", "cells"); err != nil || count != 3*n+1 {
				t.Fatalf("count=%d err=%v", count, err)
			}
			for x := 1; x <= 3; x++ {
				for _, y := range []int{0, 1, 400, 721, n - 1} {
					for name, key := range map[string][]any{"xy": {x, y}, "labels": {label(x, y)}} {
						rows, ok, err := backend.LookupIndexRows("default", "cells", name, key)
						if err != nil || !ok || len(rows) != 1 || rows[0][2] != label(x, y) {
							t.Fatalf("%s (%d,%d) got %v, %v, %v", name, x, y, rows, ok, err)
						}
					}
				}
			}
		})
	}
}

func TestIntegerIndexBulkBuild(t *testing.T) {
	const n = 4096
	table := NewTable("points", []Column{{Name: "z"}, {Name: "x"}, {Name: "y"}}, false)
	for i := range n {
		table.Rows = append(table.Rows, []any{14, int64(i % 2), i * 73 % n})
	}
	table.Rows[0][2] = int64(math.MinInt64)
	table.Rows[1][2] = int64(math.MaxInt64)
	cols := []string{"z", "x", "y"}
	if err := table.CreateSecondaryIndex("coords", cols, true); err != nil {
		t.Fatal(err)
	}
	idx := table.Indexes["coords"]
	if idx.fast != nil || len(idx.Entries) != n {
		t.Fatal("expected sorted unique entries")
	}
	for i, e := range idx.Entries {
		if len(e.RowIDs) != 1 || cap(e.RowIDs) != 1 || cap(e.Key) != len(e.Key) ||
			!bytes.Equal(e.Key, CanonicalIndexKey(table.Rows[e.RowIDs[0]])) ||
			i > 0 && bytes.Compare(idx.Entries[i-1].Key, e.Key) >= 0 {
			t.Fatalf("invalid entry %d", i)
		}
	}
	updated := []any{14, 4, 50}
	old := table.Rows[3]
	if err := table.UpdateSecondaryIndexRow(3, old, updated, []string{"coords"}); err != nil {
		t.Fatal(err)
	}
	table.Rows[3] = updated
	if idx.fast == nil || idx.Entries != nil || !slices.Equal(idx.lookup(CanonicalIndexKey(updated)), []int{3}) || len(idx.lookup(CanonicalIndexKey(old))) != 0 {
		t.Fatal("mutation did not replace the sorted image")
	}
	table.Rows[n-1] = table.Rows[0]
	if err := table.CreateSecondaryIndex("duplicate", cols, true); err == nil || table.Indexes["duplicate"] != nil {
		t.Fatal("duplicate index published")
	}
	table.Rows[n-1] = []any{14, 4, nil}
	if err := table.CreateSecondaryIndex("mixed", cols, true); err != nil || table.Indexes["mixed"].fast == nil {
		t.Fatalf("generic fallback: %v", err)
	}
}
