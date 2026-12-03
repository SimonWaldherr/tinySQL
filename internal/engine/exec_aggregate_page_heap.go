package engine

import (
	"cmp"
	"container/heap"
	"math"
)

type aggregatePageValueKind uint8

const (
	aggregatePageBoxed aggregatePageValueKind = iota
	aggregatePageInteger
	aggregatePageFloat
)

// Keep primitive ranking keys inline in reusable heap slots. Ordinary
// projected values, including exact decimals, use the standard comparator.
type aggregatePageValue struct {
	bits  uint64
	value any
	kind  aggregatePageValueKind
}

func aggregatePageKey(state *simpleAggregateState, projections []simpleAggregateProjection, position int) aggregatePageValue {
	if position < 0 {
		return aggregatePageValue{}
	}
	proj := projections[position]
	switch proj.kind {
	case aggGroupCol:
		if key, ok := state.groupValues()[proj.groupIndex].(int); ok {
			return aggregatePageValue{bits: uint64(key), kind: aggregatePageInteger}
		}
	case aggCount, aggCountDistinct:
		return aggregatePageValue{bits: uint64(*state.countAt(position)), kind: aggregatePageInteger}
	case aggSum, aggAvg:
		count := *state.countAt(position)
		if count == 0 {
			return aggregatePageValue{}
		}
		if state.optional == nil || state.optional.useRat == nil || !state.optional.useRat[position] {
			sum := state.sumAt(position)
			if proj.kind == aggAvg {
				return aggregatePageValue{bits: math.Float64bits(sum.average(count)), kind: aggregatePageFloat}
			}
			if sum.isFloat {
				return aggregatePageValue{bits: sum.bits, kind: aggregatePageFloat}
			}
			return aggregatePageValue{bits: sum.bits, kind: aggregatePageInteger}
		}
	}
	return aggregatePageValue{value: simpleAggregateProjectionValue(state, proj, position)}
}

func (v aggregatePageValue) boxed() any {
	switch v.kind {
	case aggregatePageInteger:
		return int64(v.bits)
	case aggregatePageFloat:
		return math.Float64frombits(v.bits)
	default:
		return v.value
	}
}

func compareAggregatePageValues(a, b aggregatePageValue, by OrderItem) int {
	if a.kind == aggregatePageBoxed || b.kind == aggregatePageBoxed {
		return compareOrderedValueNulls(a.boxed(), b.boxed(), by.Desc, by.Nulls)
	}
	var result int
	switch {
	case a.kind == aggregatePageInteger && b.kind == aggregatePageInteger:
		result = cmp.Compare(int64(a.bits), int64(b.bits))
	case a.kind == aggregatePageFloat && b.kind == aggregatePageFloat:
		result = cmp.Compare(math.Float64frombits(a.bits), math.Float64frombits(b.bits))
	case a.kind == aggregatePageInteger:
		result = compareOrderIntFloat(int64(a.bits), math.Float64frombits(b.bits))
	default:
		result = -compareOrderIntFloat(int64(b.bits), math.Float64frombits(a.bits))
	}
	if by.Desc {
		return -result
	}
	return result
}

type aggregatePageEntry struct {
	state    *simpleAggregateState
	keys     []aggregatePageValue
	position int
}

type aggregatePageHeap struct {
	orderBy []OrderItem
	entries []*aggregatePageEntry
}

func reverseAggregateOrder(orderBy []OrderItem) []OrderItem {
	reversed := append([]OrderItem(nil), orderBy...)
	for i := range reversed {
		item := &reversed[i]
		item.Desc = !item.Desc
		if item.Nulls == NullsFirst {
			item.Nulls = NullsLast
		} else {
			item.Nulls = NullsFirst
		}
	}
	return reversed
}

type aggregatePageEntries struct {
	freeEntries []aggregatePageEntry
	freeKeys    []aggregatePageValue
}

func (a *aggregatePageEntries) next(width, remaining int) *aggregatePageEntry {
	if len(a.freeEntries) == 0 {
		block := min(remaining, rawKeyArenaChunkRows)
		a.freeEntries = make([]aggregatePageEntry, block)
		a.freeKeys = make([]aggregatePageValue, block*width)
	}
	entry := &a.freeEntries[0]
	a.freeEntries = a.freeEntries[1:]
	entry.keys = a.freeKeys[:width:width]
	a.freeKeys = a.freeKeys[width:]
	return entry
}

func (h *aggregatePageHeap) Len() int { return len(h.entries) }
func (h *aggregatePageHeap) Less(i, j int) bool {
	return h.worse(h.entries[i], h.entries[j])
}
func (h *aggregatePageHeap) Swap(i, j int) { h.entries[i], h.entries[j] = h.entries[j], h.entries[i] }
func (h *aggregatePageHeap) Push(entry any) {
	h.entries = append(h.entries, entry.(*aggregatePageEntry))
}
func (h *aggregatePageHeap) Pop() any {
	last := len(h.entries) - 1
	entry := h.entries[last]
	h.entries[last] = nil
	h.entries = h.entries[:last]
	return entry
}

func (h *aggregatePageHeap) worse(a, b *aggregatePageEntry) bool {
	for i, by := range h.orderBy {
		if result := compareAggregatePageValues(a.keys[i], b.keys[i], by); result != 0 {
			return result > 0
		}
	}
	return a.position > b.position
}

// Retain the best groups and return only discarded entries for reuse.
func (h *aggregatePageHeap) retain(candidate *aggregatePageEntry, keep int) *aggregatePageEntry {
	if len(h.entries) < keep {
		heap.Push(h, candidate)
		return nil
	}
	worst := h.entries[0]
	if !h.worse(worst, candidate) {
		return candidate
	}
	h.entries[0] = candidate
	heap.Fix(h, 0)
	return worst
}
