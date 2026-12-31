package mbfile

import (
	"math"
	"slices"
	"testing"
)

func TestZoomIDs(t *testing.T) {
	for _, tc := range []struct {
		input   []int64
		compact bool
	}{
		{nil, true},
		{[]int64{0}, true},
		{[]int64{4, 2, 0, -2}, true},
		{[]int64{math.MinInt64, math.MaxInt64}, true},
		{[]int64{math.MaxInt64, math.MinInt64}, true},
		{[]int64{math.MaxInt64 - 1, math.MaxInt64, math.MinInt64}, false},
		{[]int64{math.MinInt64 + 1, math.MinInt64, math.MaxInt64}, false},
		{[]int64{7, 5, 3, 11, -1}, false},
		{[]int64{1, 1}, false},
		{[]int64{2, 4, 6, 2}, false},
	} {
		var ids zoomIDs
		for _, id := range tc.input {
			ids.add(id)
		}
		if (ids.list == nil) != tc.compact || ids.count != len(tc.input) {
			t.Fatalf("input %v: %+v", tc.input, ids)
		}
		slices.Sort(ids.list)
		want := slices.Clone(tc.input)
		slices.Sort(want)
		for i, id := range want {
			if got := ids.at(i); got != id {
				t.Fatalf("input %v at %d: got %d, want %d", tc.input, i, got, id)
			}
		}
	}
}

func TestZoomIDsCompactAtLimit(t *testing.T) {
	var ids zoomIDs
	for i := range 32 << 10 {
		ids.add(int64(-i))
	}
	if ids.list != nil || ids.at(0) != -32767 || ids.at(ids.count-1) != 0 {
		t.Fatal("expected compact descending rowids")
	}
}
