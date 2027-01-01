package storage

import (
	"bytes"
	"math"
	"slices"
	"testing"
)

func TestBitmapIntegerGrid(t *testing.T) {
	// Both ends of the key space have holes. Include empty, partial and
	// full words and a last word whose padding must never match.
	for _, width := range []int{160, 161} {
		table := NewTable("points", []Column{{Name: "z"}, {Name: "x"}, {Name: "y"}}, false)
		for x := 0; x < 65; x++ {
			for y := 0; y < width; y++ {
				if (x+y)%2 == 0 && x%3 != 0 || x%3 == 0 && y < 80 {
					continue
				}
				table.Rows = append(table.Rows, []any{14, x - 32, int64(y) - 80})
			}
		}
		slices.Reverse(table.Rows)
		cols := []string{"z", "x", "y"}
		if err := table.CreateSecondaryIndex("coords", cols, true); err != nil {
			t.Fatal(err)
		}
		idx := table.Indexes["coords"]
		if idx.packed == nil || idx.packed.occupied == nil || idx.packed.codes != nil || idx.packed.keys != nil {
			t.Fatal("expected bitmap grid")
		}
		entries := idx.copyColdEntries()
		for i, e := range entries {
			id := len(entries) - 1 - i
			if !slices.Equal(e.RowIDs, []int{id}) || !bytes.Equal(e.Key, CanonicalIndexKey(table.Rows[id])) {
				t.Fatalf("invalid materialized key %d", i)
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
		for x := -33; x <= 33; x++ {
			prefix := CanonicalIndexKey([]any{14, x})
			check(prefix)
			check(append(prefix, 0xff))
			for y := -81; y <= width-79; y++ {
				check(CanonicalIndexKey([]any{14, x, y}))
			}
		}
		for _, key := range [][]byte{nil, {0xff}, entries[22].Key[:17], append(entries[122].Key, 0xff), CanonicalIndexKey([]any{14, 0, "text"})} {
			check(key)
		}
		snapshot := idx.borrow()
		r := IntegerIndexRange{Index: snapshot, Prefix: []any{14}, Min: -29, Max: 28}
		var want []int
		for i := len(table.Rows) - 1; i >= 0; i-- {
			if x := table.Rows[i][1].(int); x >= -29 && x <= 28 {
				want = append(want, i)
			}
		}
		for _, desc := range []bool{false, true} {
			if desc {
				slices.Reverse(want)
			}
			for _, off := range []int{0, 63, 997, len(want) - 1, len(want), math.MaxInt} {
				got, err := r.Page(t.Context(), desc, off, 45)
				start := min(off, len(want))
				if err != nil || !slices.Equal(got, want[start:min(start+45, len(want))]) {
					t.Fatalf("page %v offset %d: %v, %v", desc, off, got, err)
				}
			}
		}
		old := table.Rows[42]
		table.Rows[42] = table.Rows[43]
		if err := table.CreateSecondaryIndex("dup", cols, true); err == nil || table.Indexes["dup"] != nil {
			t.Fatal("accepted duplicate in bitmap grid")
		}
		table.Rows[42] = old
		updated := []any{14, 90, 0}
		if err := table.UpdateSecondaryIndexRow(42, old, updated, []string{"coords"}); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(snapshot.lookup(CanonicalIndexKey(old)), []int{42}) || len(idx.lookup(CanonicalIndexKey(old))) != 0 || !slices.Equal(idx.lookup(CanonicalIndexKey(updated)), []int{42}) {
			t.Fatal("first write changed snapshot or failed to replace key")
		}
	}
}

func BenchmarkGridPage(b *testing.B) {
	table := NewTable("points", []Column{{Name: "z"}, {Name: "x"}, {Name: "y"}}, false)
	for i := range 100000 {
		x := i / 1000
		table.Rows = append(table.Rows, []any{14, x, i%1000 + x%2*1000})
	}
	if err := table.CreateSecondaryIndex("coords", []string{"z", "x", "y"}, true); err != nil {
		b.Fatal(err)
	}
	r := IntegerIndexRange{Index: table.Indexes["coords"], Prefix: []any{14}, Min: 0, Max: 99}
	dst := make([]int, 0, 20)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		got, err := r.PageInto(ctx, true, 90000, 20, dst)
		if err != nil || len(got) != 20 || got[0] != 9999 || got[19] != 9980 {
			b.Fatalf("page %v: %v", got, err)
		}
	}
}
