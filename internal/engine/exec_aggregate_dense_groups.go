package engine

import (
	"context"
	"math"
)

type denseIntegerGroupRows struct {
	firstKey int
	// Each width's two slices share one allocation. Links are one-based so
	// zero marks the end of a chain in either representation.
	starts16, next16 []uint16
	starts32, next32 []int32
}

func (g *denseIntegerGroupRows) firstRow(key int) int {
	slot := int(uint(key) - uint(g.firstKey))
	if g.starts16 != nil {
		return int(g.starts16[slot])
	}
	return int(g.starts32[slot])
}

func (g *denseIntegerGroupRows) nextRow(row int) int {
	if g.next16 != nil {
		return int(g.next16[row-1])
	}
	return int(g.next32[row-1])
}

// denseIntegerSpan verifies every key before callers use unchecked offsets.
// Unsigned subtraction also handles ranges crossing zero and rejects spans
// that would overflow an int. A zero width requests the normal hash lookup.
func denseIntegerSpan(ctx context.Context, rows [][]any, col, requiredCols int) (int, int, error) {
	if len(rows) == 0 {
		return 0, 0, nil
	}
	limit := min(uint(len(rows))*2, uint(math.MaxInt-len(rows)))
	first, last := math.MaxInt, math.MinInt
	for i, row := range rows {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return 0, 0, err
			}
		}
		if len(row) < requiredCols {
			return 0, 0, nil
		}
		key, ok := row[col].(int)
		if !ok {
			return 0, 0, nil
		}
		first, last = min(first, key), max(last, key)
		if uint(last)-uint(first) >= limit {
			return 0, 0, nil
		}
	}
	width := int(uint(last)-uint(first)) + 1
	return first, width, nil
}

// denseIntegerSlots indexes batched groups by key while newState continues
// to append groups in encounter order. Both slices share one allocation.
func (groups *aggregateGroups) denseIntegerSlots(ctx context.Context, rows [][]any, col int) (int, []*simpleAggregateState, error) {
	first, width, err := denseIntegerSpan(ctx, rows, col, col+1)
	if err != nil || width == 0 {
		return 0, nil, err
	}
	// Bound both slices by observed cardinality, even if a large input
	// alternates between just two widely separated keys.
	if width > 64 {
		enough, err := denseIntegerGroupsHaveCardinality(ctx, rows, col, first, width, width/4)
		if err != nil || !enough {
			return 0, nil, err
		}
	}
	slots := make([]*simpleAggregateState, width+min(width, len(rows)))
	groups.order = slots[width:width]
	return first, slots[:width:width], nil
}

func buildDenseIntegerGroupRows(ctx context.Context, rows [][]any, col int, projs []simpleAggregateProjection, minGroups int) (*denseIntegerGroupRows, int, error) {
	if len(rows) > math.MaxInt32 {
		return nil, 0, nil
	}
	// Processing each group as one run changes the order between groups.
	// Only direct, non-failing input reads and COUNT(*) can be reordered.
	requiredCols := col + 1
	for _, projection := range projs {
		if projection.filter != nil {
			return nil, 0, nil
		}
		switch projection.kind {
		case aggGroupCol:
			continue
		case aggCount:
			if projection.arg == nil {
				continue
			}
		case aggSum, aggAvg:
		default:
			return nil, 0, nil
		}
		if projection.argColumn == 0 {
			return nil, 0, nil
		}
		requiredCols = max(requiredCols, projection.argColumn)
	}

	// A small page only benefits once hash state for the groups would exceed
	// the compact row links. A sample avoids scanning few-value workloads.
	minGroups = max(minGroups, len(rows)/8)
	if !sampleDenseIntegerGroups(rows, col, minGroups) {
		return nil, 0, nil
	}
	first, width, err := denseIntegerSpan(ctx, rows, col, requiredCols)
	if err != nil {
		return nil, 0, err
	}
	if width < minGroups {
		return nil, 0, nil
	}
	enough, err := denseIntegerGroupsHaveCardinality(ctx, rows, col, first, width, minGroups)
	if err != nil || !enough {
		return nil, 0, err
	}

	groups := &denseIntegerGroupRows{firstKey: first}
	var groupCount int
	// The possible key span controls the slot count. Only the number of
	// source rows determines the width of the one-based values in the slots.
	if len(rows) <= math.MaxUint16 {
		slots := make([]uint16, width+len(rows))
		groups.starts16, groups.next16 = slots[:width:width], slots[width:]
		groupCount, err = linkDenseIntegerGroupRows(ctx, rows, col, first, groups.starts16, groups.next16)
	} else {
		slots := make([]int32, width+len(rows))
		groups.starts32, groups.next32 = slots[:width:width], slots[width:]
		groupCount, err = linkDenseIntegerGroupRows(ctx, rows, col, first, groups.starts32, groups.next32)
	}
	if err != nil {
		return nil, 0, err
	}
	return groups, groupCount, nil
}

func linkDenseIntegerGroupRows[L uint16 | int32](ctx context.Context, rows [][]any, col, first int, starts, next []L) (int, error) {
	groupCount := 0
	for i := len(rows) - 1; i >= 0; i-- {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return 0, err
			}
		}
		slot := int(uint(rows[i][col].(int)) - uint(first))
		previous := starts[slot]
		if previous == 0 {
			groupCount++
		}
		next[i] = previous
		starts[slot] = L(i + 1)
	}
	return groupCount, nil
}

func sampleDenseIntegerGroups(rows [][]any, col, minGroups int) bool {
	const samples = 32
	var keys [samples]int
	distinct := 0
	first, last := math.MaxInt, math.MinInt
	for i := range samples {
		row := rows[i*(len(rows)/samples)]
		if col >= len(row) {
			return false
		}
		key, ok := row[col].(int)
		if !ok {
			return false
		}
		seen := false
		for _, other := range keys[:distinct] {
			if key == other {
				seen = true
				break
			}
		}
		if !seen {
			keys[distinct] = key
			distinct++
			first, last = min(first, key), max(last, key)
		}
	}
	return distinct >= samples/2 && uint(last)-uint(first) >= uint(minGroups-1)
}

func denseIntegerGroupsHaveCardinality(ctx context.Context, rows [][]any, col, first, width, minGroups int) (bool, error) {
	const wordBits = 64
	var scratch [64]uint64
	wordCount := (width-1)/wordBits + 1
	var seen []uint64
	if wordCount <= len(scratch) {
		seen = scratch[:wordCount]
	} else {
		seen = make([]uint64, wordCount)
	}
	groups := 0
	for i, row := range rows {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return false, err
			}
		}
		slot := uint(row[col].(int)) - uint(first)
		word, bit := slot/wordBits, uint64(1)<<(slot%wordBits)
		if seen[word]&bit == 0 {
			seen[word] |= bit
			groups++
			if groups == minGroups {
				return true, nil
			}
		}
	}
	return false, nil
}

// A small integer grid can address group state directly. Validate both
// coordinates before accumulating anything so a mixed key, NULL or wide
// span can still take the ordinary composite-key path.
type denseGroupGrid struct {
	x0, y0, stride int
	slots          []*simpleAggregateState
}

func integerGroupGrid(ctx context.Context, rows [][]any, xCol, yCol int) (denseGroupGrid, error) {
	// Limit scratch to 512 KiB on 64-bit hosts and at most one slot
	// per four rows. Sparse coordinate ranges should use the hash table.
	limit := uint(min(1<<16, len(rows)/4))
	if limit == 0 {
		return denseGroupGrid{}, nil
	}
	x0, x1, y0, y1 := math.MaxInt, math.MinInt, math.MaxInt, math.MinInt
	for i, row := range rows {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return denseGroupGrid{}, err
			}
		}
		if len(row) <= max(xCol, yCol) {
			return denseGroupGrid{}, nil
		}
		x, okX := row[xCol].(int)
		y, okY := row[yCol].(int)
		if !okX || !okY {
			return denseGroupGrid{}, nil
		}
		x0, x1 = min(x0, x), max(x1, x)
		y0, y1 = min(y0, y), max(y1, y)
		if uint(x1)-uint(x0) >= limit || uint(y1)-uint(y0) >= limit {
			return denseGroupGrid{}, nil
		}
	}
	width, stride := x1-x0+1, y1-y0+1
	if width > int(limit)/stride {
		return denseGroupGrid{}, nil
	}
	return denseGroupGrid{x0: x0, y0: y0, stride: stride, slots: make([]*simpleAggregateState, width*stride)}, nil
}
