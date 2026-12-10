package storage

import (
	"slices"
	"testing"
)

func TestOrderedRangePageReturnsSmallestRowIDsPerKey(t *testing.T) {
	first := []int{2, 20}
	second := []int{31, 19, 8, 12, 17, 5, 23, 3}
	idx := &SecondaryIndex{
		Columns: []string{"reading"},
		Entries: []IndexEntry{
			{Key: CanonicalIndexKey([]any{1}), RowIDs: first},
			{Key: CanonicalIndexKey([]any{2}), RowIDs: second},
		},
	}
	original := slices.Clone(second)
	ordered := append(slices.Clone(first), second...)
	slices.Sort(ordered[len(first):])
	lo, hi := IndexRangeBound{Value: 1, Inclusive: true}, IndexRangeBound{Absent: true}

	for _, mode := range []string{"cold", "hydrated"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "hydrated" {
				idx.hydrate()
			}
			for size := 1; size <= len(ordered)+1; size++ {
				got, err := (&Table{}).LookupSecondaryIndexRangePage(idx, nil, lo, hi, size)
				want := ordered[:min(size, len(ordered))]
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("page size %d: got %v, want %v, error %v", size, got, want, err)
				}
			}
		})
	}
	if !slices.Equal(second, original) {
		t.Fatalf("seek mutated persisted postings: %v", second)
	}
}

func BenchmarkSecondaryIndexRangePage(b *testing.B) {
	const n = 100_000
	const limit = 20
	lo, hi := IndexRangeBound{Value: 0, Inclusive: true}, IndexRangeBound{Absent: true}
	for _, name := range []string{"live_singletons", "live_large_posting", "cold_large_posting", "cold_unsorted_posting"} {
		b.Run(name, func(b *testing.B) {
			idx := &SecondaryIndex{Columns: []string{"reading"}}
			if name == "live_singletons" {
				for i := range n {
					idx.Entries = append(idx.Entries, IndexEntry{
						Key: CanonicalIndexKey([]any{i}), RowIDs: []int{i},
					})
				}
			} else {
				ids := make([]int, n)
				for i := range ids {
					ids[i] = i
					if name == "cold_unsorted_posting" {
						ids[i] = (i * 17) % n
					}
				}
				idx.Entries = []IndexEntry{{Key: CanonicalIndexKey([]any{0}), RowIDs: ids}}
			}
			if name == "live_singletons" || name == "live_large_posting" {
				idx.hydrate()
			}
			table := &Table{}
			b.ReportAllocs()
			for b.Loop() {
				rows, err := table.LookupSecondaryIndexRangePage(idx, nil, lo, hi, limit)
				if err != nil || len(rows) != limit || rows[0] != 0 || rows[limit-1] != limit-1 {
					b.Fatalf("unexpected page %v, error %v", rows, err)
				}
			}
		})
	}
}
