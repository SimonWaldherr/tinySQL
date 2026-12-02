package engine

import (
	"context"
	"sort"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// A confirmed ordered integer input contains every group's rows in one run.
// Accumulate each run once, holding state only for the page heap and the
// current run. Check order before any aggregate expression is evaluated so a
// mixed or unordered input can use the regular plan without repeating work.
func executeOrderedIntegerGroupPage(env ExecEnv, plan *simpleAggregatePlan, source *simpleSelectPlan) (*ResultSet, bool, error) {
	rows := plan.table.Rows
	if len(rows) < aggregateBatchMinRows || len(plan.groupCols) != 1 || len(plan.groupExprs) != 0 ||
		plan.where != nil || source.rowIDs != nil || plan.having != nil || plan.resultEvals != nil ||
		len(plan.orderBy) == 0 || plan.limit == nil || *plan.limit <= 0 {
		return nil, false, nil
	}
	groupCol := plan.groupCols[0]
	if plan.table.Cols[groupCol].Type != storage.IntType {
		return nil, false, nil
	}
	keep := boundedLimitRows(plan.limit, plan.offset, len(rows))
	if keep > len(rows)/2 {
		return nil, false, nil
	}
	minGroups := max(16, keep*2)
	groupCount, err := countOrderedIntegerGroups(env.ctx, rows, groupCol, minGroups)
	if err != nil {
		return nil, true, err
	}
	if groupCount < minGroups {
		return nil, false, nil
	}

	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/AGGREGATE", "bounded page over ordered integer groups")
		defer scanPhase.finish(-1)
	}
	positions := aggregateOrderProjections(plan)
	heap := orderedValueRowHeap{orderBy: plan.orderBy, items: make([]orderedValueRow, 0, keep)}
	keysArena := make([]any, 0, min(keep+1, rawKeyArenaChunkRows)*len(positions))
	// Each key slice is a unique slot. Its accumulator can be reset only
	// when the heap returns the discarded slot to the caller.
	states := make(map[*any]*simpleAggregateState, keep+1)
	groups := newAggregateGroups(plan.projs, 1)
	var keys []any
	for start := 0; start < len(rows); {
		if keys == nil {
			keysArena, keys = reserveKeySlots(keysArena, len(positions))
		}
		state := states[&keys[0]]
		if state == nil {
			state = groups.arena.next()
			states[&keys[0]] = state
		} else {
			clear(state.counts)
			clear(state.sums)
			clear(state.groupValues[:cap(state.groupValues)])
			state.optional = nil
		}
		key := rows[start][groupCol]
		state.groupValues[0] = key
		end := start
		for end < len(rows) && rows[end][groupCol] == key {
			if end&63 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return nil, true, err
				}
			}
			if err := accumulateSimpleAggregateState(env, source, rows[end], state, plan.projs); err != nil {
				return nil, true, err
			}
			end++
		}
		setAggregateOrderKeys(keys, plan.projs, positions, state)
		keys = heap.pushBounded(orderedValueRow{keys: keys, idx: start}, keep)
		start = end
	}
	scanPhase.finish(int64(groupCount))

	var sortPhase *queryPhase
	if env.profile != nil {
		_, sortPhase = startQueryPhase(env, "SORT", "order retained aggregate states")
	}
	sort.Sort(orderedValueRowsAsc{orderBy: plan.orderBy, items: heap.items})
	sortPhase.finish(int64(keep))
	start := 0
	if plan.offset != nil {
		start = max(*plan.offset, 0)
	}
	page := make([]*simpleAggregateState, keep-start)
	for i, item := range heap.items[start:] {
		page[i] = states[&item.keys[0]]
	}
	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "materialize aggregate results")
	}
	result := simpleAggregateResultSet(plan.projs, plan.outputCols, page)
	projectPhase.finish(int64(len(result.Rows)))
	return result, true, nil
}

func countOrderedIntegerGroups(ctx context.Context, rows [][]any, col, minGroups int) (int, error) {
	firstRow, lastRow := rows[0], rows[len(rows)-1]
	if col >= len(firstRow) || col >= len(lastRow) {
		return 0, nil
	}
	first, firstInt := firstRow[col].(int)
	last, lastInt := lastRow[col].(int)
	// Within this range an ordered integer input cannot sufficiently
	// outnumber the requested prefix. Unsigned subtraction covers the
	// full span even when the two endpoints have different signs.
	if !firstInt || !lastInt || last < first || uint(last)-uint(first) < uint(minGroups-1) {
		return 0, nil
	}
	if !sampleOrderedIntegerGroups(rows, col, first) {
		return 0, nil
	}
	var previous, groups int
	for i, row := range rows {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return 0, err
			}
		}
		if col >= len(row) {
			return 0, nil
		}
		key, ok := row[col].(int)
		if !ok || (i != 0 && key < previous) {
			return 0, nil
		}
		if i == 0 || key != previous {
			groups++
			previous = key
		}
	}
	return groups, nil
}

// A broad key span can still contain only a few groups. Sample evenly spaced
// rows to avoid a complete prepass in that case. The sample only gates the
// optimization. The pass that follows still verifies every row.
func sampleOrderedIntegerGroups(rows [][]any, col, first int) bool {
	const samples = 32
	stride := len(rows) / samples
	previous, groups := first, 1
	for i := 1; i < samples; i++ {
		row := rows[i*stride]
		if col >= len(row) {
			return false
		}
		key, ok := row[col].(int)
		if !ok || key < previous {
			return false
		}
		if key != previous {
			groups++
			if groups == 8 {
				return true
			}
			previous = key
		}
	}
	return false
}
