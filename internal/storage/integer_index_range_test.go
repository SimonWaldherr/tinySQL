package storage

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
)

func TestIntegerIndexRangePages(t *testing.T) {
	idx := &SecondaryIndex{Columns: []string{"tenant", "id"}}
	add := func(tenant string, id any, posting ...int) {
		idx.Entries = append(idx.Entries, IndexEntry{Key: CanonicalIndexKey([]any{tenant, id}), RowIDs: posting})
	}
	add("a", 9, 0)
	add("b", nil, 1)
	add("b", int64(math.MinInt64), 2)
	add("b", -1, 21, 5, 8, 3, 11)
	add("b", 0, 7)
	add("b", int64(math.MaxInt64), 12, 9)
	add("c", 1, 17)
	r := IntegerIndexRange{Index: idx, Prefix: []any{"b"}, Min: math.MinInt64, Max: math.MaxInt64}
	for _, mode := range []string{"cold", "live"} {
		if mode == "live" {
			idx.hydrate()
		}
		for desc, all := range map[bool][]int{
			false: {2, 3, 5, 8, 11, 21, 7, 9, 12},
			true:  {9, 12, 7, 3, 5, 8, 11, 21, 2},
		} {
			for skip := 0; skip <= len(all)+1; skip++ {
				for n := 1; n <= len(all)+1; n++ {
					got, err := r.Page(t.Context(), desc, skip, n)
					want := all[min(skip, len(all)):min(skip+n, len(all))]
					if err != nil || !slices.Equal(got, want) {
						t.Fatalf("%s desc=%t offset=%d limit=%d: %v, %v; want %v", mode, desc, skip, n, got, err, want)
					}
				}
			}
		}
	}
	if !slices.Equal(idx.Entries[3].RowIDs, []int{21, 5, 8, 3, 11}) {
		t.Fatal("modified shared posting")
	}
}

func TestIntegerIndexRangeReverseAfterUpdates(t *testing.T) {
	idx := &SecondaryIndex{Columns: []string{"id"}, fast: NewSkipList()}
	const n = 5003
	key := func(i int) []byte { return AppendCanonicalIndexInt(nil, int64(i)) }
	for i := range n {
		id := i * 71 % n
		idx.fast.Insert(key(id), id)
	}
	for i := 0; i < n; i += 4 {
		idx.fast.Remove(key(i), i)
	}
	for _, upper := range []int{0, 1, 7, 77, 1024, n - 1, n + 1} {
		r := IntegerIndexRange{Index: idx, Min: 1, Max: int64(upper)}
		got, err := r.Page(t.Context(), true, 0, n)
		var want []int
		for i := min(upper, n-1); i >= 1; i-- {
			if i%4 != 0 {
				want = append(want, i)
			}
		}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("upper=%d: %d rows, want %d, error %v", upper, len(got), len(want), err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r := IntegerIndexRange{Index: idx, Min: 0, Max: n}
	calls := 0
	err := r.Visit(ctx, true, func(_ []int, _ bool) bool {
		calls++
		if calls == 10 {
			cancel()
		}
		return true
	})
	if !errors.Is(err, context.Canceled) || calls > 266 {
		t.Fatalf("cancel after %d calls: %v", calls, err)
	}
}

func TestIntegerIndexRangeIncludesUpperSuffixes(t *testing.T) {
	idx := &SecondaryIndex{Columns: []string{"layer", "x", "y"}}
	for i, x := range []int64{math.MinInt64, -1, 0, math.MaxInt64} {
		for j, y := range []int64{math.MinInt64, 0, math.MaxInt64} {
			key := CanonicalIndexKey([]any{"a", x, y})
			idx.Entries = append(idx.Entries, IndexEntry{Key: key, RowIDs: []int{3*i + j}})
		}
	}
	idx.Entries = append(idx.Entries, IndexEntry{Key: CanonicalIndexKey([]any{"b", 0, 0}), RowIDs: []int{12}})
	r := IntegerIndexRange{Index: idx, Prefix: []any{"a"}, Min: -1, Max: math.MaxInt64}
	for _, mode := range []string{"cold", "live"} {
		if mode == "live" {
			idx.hydrate()
		}
		for desc, want := range map[bool][]int{
			false: {3, 4, 5, 6, 7, 8, 9, 10, 11},
			true:  {11, 10, 9, 8, 7, 6, 5, 4, 3},
		} {
			got, err := r.Page(t.Context(), desc, 0, 20)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("%s desc=%t: %v, %v, want %v", mode, desc, got, err, want)
			}
		}
	}
}
