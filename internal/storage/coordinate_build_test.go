package storage

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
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
	t.Run("compact", func(t *testing.T) { checkIntegerIndexBuild(t, false) })
	t.Run("wide", func(t *testing.T) { checkIntegerIndexBuild(t, true) })
}

func checkIntegerIndexBuild(t *testing.T, wide bool) {
	const n = 4096
	table := NewTable("points", []Column{{Name: "z"}, {Name: "x"}, {Name: "y"}}, false)
	for i := range n {
		table.Rows = append(table.Rows, []any{14, int64(i % 2), 3 * (i * 73 % n)})
	}
	if wide {
		table.Rows[0][2] = int64(math.MinInt64)
		table.Rows[1][2] = int64(math.MaxInt64)
	}
	cols := []string{"z", "x", "y"}
	if err := table.CreateSecondaryIndex("coords", cols, true); err != nil {
		t.Fatal(err)
	}
	idx := table.Indexes["coords"]
	if idx.fast != nil || idx.packed == nil || (idx.packed.codes == nil) != wide || idx.Len() != n {
		t.Fatal("expected sorted unique entries")
	}
	for i := range n {
		e := idx.coldEntry(i, nil)
		if len(e.RowIDs) != 1 || cap(e.RowIDs) != 1 || cap(e.Key) != len(e.Key) ||
			!bytes.Equal(e.Key, CanonicalIndexKey(table.Rows[e.RowIDs[0]])) ||
			i > 0 && bytes.Compare(idx.coldEntry(i-1, nil).Key, e.Key) >= 0 {
			t.Fatalf("invalid entry %d", i)
		}
	}
	snapshot := idx.borrow()
	exported := idx.clone()
	exported.materialize()
	exported.Entries[0].Key[0] ^= 255
	if bytes.Equal(exported.Entries[0].Key, idx.coldEntry(0, nil).Key) {
		t.Fatal("materialization aliases packed keys")
	}
	updated := []any{14, 4, 50}
	old := table.Rows[3]
	if err := table.UpdateSecondaryIndexRow(3, old, updated, []string{"coords"}); err != nil {
		t.Fatal(err)
	}
	table.Rows[3] = updated
	if !slices.Equal(snapshot.lookup(CanonicalIndexKey(old)), []int{3}) || snapshot.Len() != n {
		t.Fatal("write changed borrowed snapshot")
	}
	for _, desc := range []bool{false, true} {
		r := IntegerIndexRange{Index: snapshot, Prefix: []any{14, 0}, Min: math.MinInt64, Max: math.MaxInt64}
		ids, err := r.Page(t.Context(), desc, 0, 3)
		if err != nil || len(ids) != 3 {
			t.Fatalf("range %v: %v", ids, err)
		}
		for j, id := range ids {
			pos := j
			if desc {
				pos = n/2 - 1 - j
			}
			if id != snapshot.coldEntry(pos, nil).RowIDs[0] {
				t.Fatalf("descending=%t: wrong positions %v", desc, ids)
			}
		}
	}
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

func TestPackedIntegerWidths(t *testing.T) {
	for _, tc := range []struct {
		lo, hi int64
		want   any
	}{
		{-128, 127, integerCodes[uint8](nil)},
		{-128, 128, integerCodes[uint16](nil)},
		{-32768, 32768, integerCodes[uint32](nil)},
		{math.MinInt64, math.MaxInt64, integerCodes[uint64](nil)},
	} {
		table := &Table{Rows: [][]any{{14, tc.hi}, {14, tc.lo}, {14, 0}}}
		idx := &SecondaryIndex{Name: "coords"}
		p, err := table.buildIntegerEntries(idx, []int{0, 1})
		if err != nil || p == nil {
			t.Fatalf("build: %v", err)
		}
		if reflect.TypeOf(p.codes) != reflect.TypeOf(tc.want) {
			t.Fatalf("got %T, want %T", p.codes, tc.want)
		}
		idx.packed = p
		entries := idx.copyColdEntries()
		for i, id := range []int{1, 2, 0} {
			key := CanonicalIndexKey(table.Rows[id])
			if !bytes.Equal(entries[i].Key, key) || !slices.Equal(idx.lookup(key), []int{id}) {
				t.Fatalf("%T: incorrect key for row %d", p.codes, id)
			}
		}
	}
}

func TestDenseIntegerGrid(t *testing.T) {
	table := NewTable("points", []Column{{Name: "z"}, {Name: "x"}, {Name: "y"}}, false)
	const n = 4500
	for i := range n {
		j := i * 73 % n
		table.Rows = append(table.Rows, []any{14, j/75 - 30, int64(math.MinInt64) + int64(j%75)})
	}
	cols := []string{"z", "x", "y"}
	if err := table.CreateSecondaryIndex("coords", cols, true); err != nil {
		t.Fatal(err)
	}
	idx := table.Indexes["coords"]
	if idx.packed == nil || !idx.packed.dense || idx.packed.codes != nil || idx.packed.keys != nil {
		t.Fatal("expected implicit keys")
	}
	snapshot := idx.borrow()
	entries := idx.copyColdEntries()
	for pos, entry := range entries {
		id := entry.RowIDs[0]
		key := CanonicalIndexKey(table.Rows[id])
		if !bytes.Equal(entry.Key, key) || !slices.Equal(idx.lookup(key), []int{id}) || pos > 0 && bytes.Compare(entries[pos-1].Key, key) >= 0 {
			t.Fatalf("invalid entry at %d", pos)
		}
	}
	check := func(key []byte) {
		t.Helper()
		got, found := idx.coldSearch(key)
		want, exact := slices.BinarySearchFunc(entries, key, func(e IndexEntry, k []byte) int { return bytes.Compare(e.Key, k) })
		if got != want || found != exact {
			t.Fatalf("key %x: got (%d,%t), want (%d,%t)", key, got, found, want, exact)
		}
	}
	for _, values := range [][]any{{13}, {15}, {14, -31}, {14, 30}, {14, 4, 0}, {14, 4, 0.5}, {14, "text"}, {14, nil}} {
		check(CanonicalIndexKey(values))
	}
	for _, pos := range []int{0, 137, n - 1} {
		key := entries[pos].Key
		for i := range len(key) {
			check(key[:i])
		}
		check(append(key, 0xff))
	}
	for _, desc := range []bool{false, true} {
		r := IntegerIndexRange{Index: idx, Prefix: []any{14, -30}, Min: math.MinInt64, Max: math.MinInt64 + 4}
		ids, err := r.Page(t.Context(), desc, 1, 2)
		if err != nil || len(ids) != 2 {
			t.Fatalf("page %v: %v", ids, err)
		}
		for i, id := range ids {
			pos := 1 + i
			if desc {
				pos = 3 - i
			}
			if id != entries[pos].RowIDs[0] {
				t.Fatalf("wrong page %v", ids)
			}
		}
	}
	old := table.Rows[1]
	table.Rows[1] = table.Rows[0]
	if err := table.CreateSecondaryIndex("dup", cols, true); err == nil || table.Indexes["dup"] != nil {
		t.Fatal("accepted duplicate in grid")
	}
	table.Rows[1] = old
	updated := []any{14, 40, 0}
	if err := table.UpdateSecondaryIndexRow(1, old, updated, []string{"coords"}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(snapshot.lookup(CanonicalIndexKey(old)), []int{1}) || len(idx.lookup(CanonicalIndexKey(old))) != 0 || !slices.Equal(idx.lookup(CanonicalIndexKey(updated)), []int{1}) {
		t.Fatal("first write changed snapshot or failed to replace key")
	}
}
