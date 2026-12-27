package storage

import (
	"bytes"
	"errors"
	"math"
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
