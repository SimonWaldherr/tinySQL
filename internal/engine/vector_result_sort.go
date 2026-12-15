package engine

import (
	"math"
	"slices"
)

const vecResultSortMin = 256

// Equal rows have identical bits except for signed zero; NaNs also violate
// the ordering contract. Reordered paths retain the old heap logic for both.
func vecScoredRowReorderable(row vecScoredRow) bool {
	return !math.IsNaN(row.distance) && math.Float64bits(row.distance) != uint64(1)<<63
}

// Full result sets and HNSW beams already own a max heap. Place each
// extracted row directly at its final position in the same buffer.
func sortVecResultHeap(rows vecScoredHeap) {
	if len(rows) >= vecResultSortMin && orderLargeVecHeap(rows) {
		return
	}
	for n := len(rows) - 1; n > 0; n-- {
		rows[0], rows[n] = rows[n], rows[0]
		vecScoredHeapDown(rows[:n], 0)
	}
}

// A globally worst-first heap needs only reversal. Otherwise validate the
// heap before draining bottom-up so malformed inputs keep the usual pop order.
func orderLargeVecHeap(rows vecScoredHeap) bool {
	if !vecScoredRowReorderable(rows[0]) {
		return false
	}
	for i := 1; i < len(rows); i++ {
		if !vecScoredRowReorderable(rows[i]) {
			return false
		}
		if vecScoredRowLess(rows[i-1], rows[i]) {
			// The preceding, ordered prefix already satisfies the heap property.
			for j := i; j < len(rows); j++ {
				if !vecScoredRowReorderable(rows[j]) || rows.Less(j, (j-1)/2) {
					return false
				}
			}
			drainVecHeap(rows)
			return true
		}
	}
	slices.Reverse(rows)
	return true
}

// Keep the distance and tie comparisons separate so the common unequal
// case can select a child index with a conditional move.
func (h vecScoredHeap) worseChild(left, right int) int {
	a, b := h[left], h[right]
	if a.distance == b.distance {
		if a.rowIdx < b.rowIdx {
			left = right
		}
	} else if a.distance < b.distance {
		left = right
	}
	return left
}

// The last hit usually lands near the leaves. Move the worse child up
// until reaching a leaf, then insert the last hit upwards along that path.
// This avoids comparing the replacement with every child on the way down.
func drainVecHeap(rows vecScoredHeap) {
	for n := len(rows) - 1; n > 0; n-- {
		last := rows[n]
		rows[n] = rows[0]
		i := 0
		for i < n/2 {
			child := 2*i + 1
			if right := child + 1; right < n {
				child = rows.worseChild(child, right)
			}
			rows[i] = rows[child]
			i = child
		}
		for i > 0 {
			parent := (i - 1) / 2
			if !vecScoredRowLess(rows[parent], last) {
				break
			}
			rows[i] = rows[parent]
			i = parent
		}
		rows[i] = last
	}
}
