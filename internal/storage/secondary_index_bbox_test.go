package storage

import (
	"bytes"
	"errors"
	"math"
	"slices"
	"testing"
)

func TestViewportNextComponentFilter(t *testing.T) {
	// Compare the numeric shortcut with the canonical byte ordering, including
	// exclusive endpoints where no successor or predecessor exists.
	for _, values := range [][]any{
		{int64(math.MinInt64), int64(-1), int64(0), int64(1), int64(math.MaxInt64)},
		{math.Inf(-1), -0.5, math.Copysign(0, -1), 0.0, math.SmallestNonzeroFloat64, math.Inf(1)},
	} {
		bounds := []IndexRangeBound{{Absent: true}}
		for _, v := range values {
			bounds = append(bounds, IndexRangeBound{Value: v}, IndexRangeBound{Value: v, Inclusive: true})
		}
		for _, lo := range bounds {
			for _, hi := range bounds {
				f := newNextComponentFilter(IndexNextBounds{Lo: lo, Hi: hi})
				if f == nil {
					if !(lo.Absent && hi.Absent || lo.Value == int64(math.MaxInt64) && !lo.Inclusive ||
						hi.Value == int64(math.MinInt64) && !hi.Inclusive) {
						t.Fatalf("unexpectedly disabled filtering for %+v and %+v", lo, hi)
					}
					continue // disabled pre-filter keeps all rows for the residual
				}
				for _, v := range values {
					key := CanonicalIndexKey([]any{v})
					l := bytes.Compare(key, CanonicalIndexKey([]any{lo.Value}))
					h := bytes.Compare(key, CanonicalIndexKey([]any{hi.Value}))
					want := !lo.Absent && (l < 0 || l == 0 && !lo.Inclusive) ||
						!hi.Absent && (h > 0 || h == 0 && !hi.Inclusive)
					if f.excludes(key) != want {
						t.Fatalf("%v between %+v and %+v: want excluded=%v", v, lo, hi, want)
					}
				}
			}
		}
	}
}

func TestViewportRejectsNonNumericBounds(t *testing.T) {
	idx := &SecondaryIndex{Columns: []string{"lat", "lon"}}
	for _, v := range []any{"12345678", []byte("12345678")} {
		lo := IndexRangeBound{Value: v, Inclusive: true}
		hi := IndexRangeBound{Absent: true}
		if IndexRangeComponentEncodable(v) || newNextComponentFilter(IndexNextBounds{Lo: lo, Hi: hi}) != nil {
			t.Fatalf("accepted %T as a numeric range", v)
		}
		if _, err := (&Table{}).LookupSecondaryIndexRange(idx, nil, lo, hi); !errors.Is(err, ErrIndexRangeUnsupported) {
			t.Fatalf("%T: expected unsupported range, got %v", v, err)
		}
	}
}

func TestViewportRetainsUnknownCoordinates(t *testing.T) {
	lo := IndexRangeBound{Value: -4.5, Inclusive: true}
	hi := IndexRangeBound{Value: -3.0, Inclusive: true}
	filter := newNextComponentFilter(IndexNextBounds{Lo: lo, Hi: hi})
	if filter == nil {
		t.Fatal("expected a numeric pre-filter")
	}
	malformed := CanonicalIndexKey([]any{1.0})
	malformed[4] = 7
	for _, key := range [][]byte{nil, malformed, malformed[:9], CanonicalIndexKey([]any{nil, 2.0}),
		CanonicalIndexKey([]any{1}), CanonicalIndexKey([]any{"12345678"})} {
		if filter.excludes(key) {
			t.Fatalf("pruned unknown coordinate %x", key)
		}
	}
	// A malformed leading component must invalidate the entire attempt.
	idx := &SecondaryIndex{
		Columns: []string{"lat", "lon"},
		Entries: []IndexEntry{{Key: malformed, RowIDs: []int{0}}},
	}
	if _, err := (&Table{}).LookupSecondaryIndexRange(idx, nil, IndexRangeBound{Absent: true}, hi); !errors.Is(err, ErrIndexRangeUnsupported) {
		t.Fatalf("malformed leading coordinate: got %v", err)
	}
}

func TestNumericBoxSkipsOnlyExcludedKeys(t *testing.T) {
	table := &Table{}
	list := NewSkipList()
	add := func(x, y any, id int) {
		list.Insert(CanonicalIndexKey([]any{x, y}), id)
	}
	for i := 4095; i >= 0; i-- {
		add(i%4, int64(i/4-512), i)
	}
	add(1, int64(0), 4096)
	add(1, int64(math.MinInt64), 4097)
	add(2, int64(math.MaxInt64), 4098)
	columns := []string{"x", "y"}
	check := func(list *SkipList) {
		t.Helper()
		if list.pairTags != [2]byte{2, 2} {
			t.Fatal("numeric pair walk disabled")
		}
		cold := &SecondaryIndex{Columns: columns, Entries: list.All()}
		live := &SecondaryIndex{Columns: columns, fast: list}
		first := []IndexRangeBound{{Absent: true}, {Value: 1}, {Value: 2, Inclusive: true}}
		second := []IndexRangeBound{{Absent: true}, {Value: int64(math.MinInt64), Inclusive: true}, {Value: -5}, {Value: 2, Inclusive: true}, {Value: int64(math.MaxInt64)}}
		for _, lo := range first {
			for _, hi := range first {
				if lo.Absent && hi.Absent {
					continue
				}
				for _, low := range second {
					for _, high := range second {
						bounds := &IndexNextBounds{Lo: low, Hi: high}
						want, err := table.LookupSecondaryIndexRangeNext(cold, nil, lo, hi, bounds)
						if err != nil {
							t.Fatal(err)
						}
						got, err := table.LookupSecondaryIndexRangeNext(live, nil, lo, hi, bounds)
						if err != nil || !slices.Equal(got, want) {
							t.Fatalf("bounds %v %v %v: got %d rows, want %d, err=%v", lo, hi, bounds, len(got), len(want), err)
						}
					}
				}
			}
		}
	}
	check(list)
	list.buildNumericBands()
	if len(list.bands) == 0 {
		t.Fatal("expected second-axis directory")
	}
	check(list)
	check(list.Clone())
	check(newSkipListFromEntries(list.All()))
	list.Remove(CanonicalIndexKey([]any{1, 0}), 4096)
	check(list)
	add(2, 999, 4099)
	if list.bands != nil {
		t.Fatal("new key left stale bands")
	}
	check(list)
	list.buildNumericBands()
	list.Remove(CanonicalIndexKey([]any{2, 999}), 4099)
	check(list)
	list.buildNumericBands()
	list.renumberAfterRemoval([]int{0, 3, 7})
	if list.bands != nil {
		t.Fatal("renumber left stale bands")
	}
	check(list)
}

func TestNumericBoxFallsBackAfterMixedInsert(t *testing.T) {
	for _, value := range []any{nil, "outside", 42} {
		list := NewSkipList()
		for i := range 1000 {
			list.Insert(CanonicalIndexKey([]any{1.0, float64(i)}), i)
		}
		list.Insert(CanonicalIndexKey([]any{1.0, value}), 1000)
		if list.pairTags != [2]byte{} {
			t.Fatalf("retained numeric tags after inserting %T", value)
		}
		idx := &SecondaryIndex{Columns: []string{"x", "y"}, fast: list}
		x := IndexRangeBound{Value: 1.0, Inclusive: true}
		y := IndexRangeBound{Value: 90.0, Inclusive: true}
		got, err := (&Table{}).LookupSecondaryIndexRangeNext(idx, nil, x, x, &IndexNextBounds{Lo: y, Hi: y})
		if err != nil || !slices.Equal(got, []int{90, 1000}) {
			t.Fatalf("lost residual candidate for %T: %v, %v", value, got, err)
		}
	}
}

func TestNumericBandsBulkBuild(t *testing.T) {
	table := NewTable("locations", []Column{{Name: "lat", Type: FloatType}, {Name: "lon", Type: FloatType}}, false)
	var want []int
	for i := range 8192 {
		x, y := float64((i*853)%8192), float64((i*7)%41)
		table.Rows = append(table.Rows, []any{x, y})
		if x > 1000 && x <= 7000 && y >= 2 && y < 5 {
			want = append(want, i)
		}
	}
	if err := table.CreateSecondaryIndex("coords", []string{"lat", "lon"}, false); err != nil {
		t.Fatal(err)
	}
	idx := table.Indexes["coords"]
	if len(idx.fast.bands) == 0 {
		t.Fatal("missing bands on a bulk-built coordinate index")
	}
	lo, hi := IndexRangeBound{Value: 1000.0}, IndexRangeBound{Value: 7000.0, Inclusive: true}
	second := &IndexNextBounds{Lo: IndexRangeBound{Value: 2.0, Inclusive: true}, Hi: IndexRangeBound{Value: 5.0}}
	got, err := table.LookupSecondaryIndexRangeNext(idx, nil, lo, hi, second)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %d rows, want %d, err=%v", len(got), len(want), err)
	}
}
