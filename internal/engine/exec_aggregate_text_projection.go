//go:build !tinygo && !tinygo.wasm && !baremetal

package engine

import "sort"

type linkedTextGroupRows struct {
	rows     [][]any
	next     []uint16
	groupCol int
}

func (linked linkedTextGroupRows) accumulate(env ExecEnv, source *simpleSelectPlan, projs []simpleAggregateProjection, state *simpleAggregateState, first uint16, accumulated *int) error {
	state.groupValues()[0] = linked.rows[first-1][linked.groupCol]
	for link := first; link != 0; link = linked.next[link-1] {
		if *accumulated&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return err
			}
		}
		if err := accumulateSimpleAggregateState(env, source, linked.rows[link-1], state, projs); err != nil {
			return err
		}
		*accumulated++
	}
	return nil
}

type textGroupPageProjections struct {
	ordered    []simpleAggregateProjection
	remaining  []simpleAggregateProjection
	orderSlots []int // one-based sort key slot for each output projection
	keyIndexes []int // projection index in ordered for each sort key slot
}

// Text group keys and extrema are already stored values. Their heap keys
// can also serve as final projected values, so the two passes can evaluate
// disjoint sets of aggregates.
func planTextGroupPageProjections(projs []simpleAggregateProjection, positions []int) (textGroupPageProjections, bool) {
	for _, position := range positions {
		if position < 0 {
			return textGroupPageProjections{}, false
		}
		switch projs[position].kind {
		case aggGroupCol, aggMin, aggMax:
		default:
			return textGroupPageProjections{}, false
		}
	}
	page := textGroupPageProjections{
		ordered:    make([]simpleAggregateProjection, 0, len(positions)),
		orderSlots: make([]int, len(projs)),
		keyIndexes: make([]int, len(positions)),
	}
	for i, position := range positions {
		if previous := page.orderSlots[position]; previous != 0 {
			page.keyIndexes[i] = page.keyIndexes[previous-1]
			continue
		}
		page.orderSlots[position] = i + 1
		page.keyIndexes[i] = len(page.ordered)
		page.ordered = append(page.ordered, projs[position])
	}
	if len(page.ordered) == len(projs) {
		return textGroupPageProjections{}, false
	}
	page.remaining = make([]simpleAggregateProjection, 0, len(projs)-len(page.ordered))
	for i, proj := range projs {
		if page.orderSlots[i] == 0 {
			page.remaining = append(page.remaining, proj)
		}
	}
	return page, true
}

func executeTextGroupPageProjections(env ExecEnv, plan *simpleAggregatePlan, source *simpleSelectPlan,
	linked linkedTextGroupRows, firstRows []uint16, projs textGroupPageProjections, start, keep int) (*ResultSet, error) {
	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/AGGREGATE", "rank keys over linked text groups")
		defer scanPhase.finish(-1)
	}
	state := newSimpleAggregateState([]any{nil}, projs.ordered)
	top := orderedValueRowHeap{orderBy: plan.orderBy, items: make([]orderedValueRow, 0, keep)}
	keyArena := make([]any, 0, min(keep+1, rawKeyArenaChunkRows)*len(projs.keyIndexes))
	var keys []any
	accumulated := 0
	for _, first := range firstRows {
		state.reset()
		if err := linked.accumulate(env, source, projs.ordered, state, first, &accumulated); err != nil {
			return nil, err
		}
		if keys == nil {
			keyArena, keys = reserveKeySlots(keyArena, len(projs.keyIndexes))
		}
		setAggregateOrderKeys(keys, projs.ordered, projs.keyIndexes, state)
		keys = top.pushBounded(orderedValueRow{keys: keys, idx: int(first) - 1}, keep)
	}
	scanPhase.finish(int64(len(firstRows)))

	var sortPhase *queryPhase
	if env.profile != nil {
		_, sortPhase = startQueryPhase(env, "SORT", "order retained aggregate keys")
	}
	sort.Sort(orderedValueRowsAsc{orderBy: plan.orderBy, items: top.items})
	sortPhase.finish(int64(keep))

	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "accumulate remaining page projections")
		defer projectPhase.finish(-1)
	}
	state = newSimpleAggregateState([]any{nil}, projs.remaining)
	result := &ResultSet{Cols: plan.outputCols, Rows: make([]Row, 0, keep-start)}
	for _, item := range top.items[start:] {
		state.reset()
		if err := linked.accumulate(env, source, projs.remaining, state, uint16(item.idx+1), &accumulated); err != nil {
			return nil, err
		}
		row := make(Row, len(plan.projs))
		remaining := 0
		for i, proj := range plan.projs {
			var value any
			if slot := projs.orderSlots[i]; slot != 0 {
				value = item.keys[slot-1]
			} else {
				value = simpleAggregateProjectionValue(state, proj, remaining)
				remaining++
			}
			putVal(row, proj.name, value)
		}
		result.Rows = append(result.Rows, row)
	}
	projectPhase.finish(int64(len(result.Rows)))
	return result, nil
}
