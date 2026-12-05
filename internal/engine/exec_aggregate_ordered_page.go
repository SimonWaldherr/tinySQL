package engine

import (
	"container/heap"
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// For ordered or linked groups, keep aggregate state for only the page heap
// and its current candidate.
func executeBoundedGroupPage(env ExecEnv, plan *simpleAggregatePlan, source *simpleSelectPlan) (*ResultSet, bool, error) {
	rows := plan.table.Rows
	if len(rows) < aggregateBatchMinRows || len(plan.groupCols) != 1 || len(plan.groupExprs) != 0 ||
		plan.where != nil || source.rowIDs != nil || plan.having != nil || plan.resultEvals != nil ||
		len(plan.orderBy) == 0 || (plan.limit == nil && plan.offset == nil) || (plan.limit != nil && *plan.limit <= 0) {
		return nil, false, nil
	}
	groupCol := plan.groupCols[0]
	switch plan.table.Cols[groupCol].Type {
	case storage.IntType:
		return executeIntegerGroupPage(env, plan, source, groupCol)
	case storage.TextType:
		return executeTextGroupPage(env, plan, source, groupCol)
	default:
		return nil, false, nil
	}
}

func executeIntegerGroupPage(env ExecEnv, plan *simpleAggregatePlan, source *simpleSelectPlan, groupCol int) (*ResultSet, bool, error) {
	rows := plan.table.Rows
	offset := 0
	if plan.offset != nil {
		offset = max(*plan.offset, 0)
	}
	end := boundedLimitRows(plan.limit, plan.offset, len(rows))
	suffix := end > len(rows)/2
	var minGroups int
	if suffix {
		// If at least half the input rows are skipped as groups, an ordered
		// suffix needs at most half the groups. Count the runs before sizing it.
		if offset < len(rows)-len(rows)/2 || offset >= len(rows) {
			return nil, false, nil
		}
		minGroups = max(16, offset+1)
	} else {
		minGroups = max(16, end*2)
	}
	groupCount, err := countOrderedIntegerGroups(env.ctx, rows, groupCol, minGroups)
	if err != nil {
		return nil, true, err
	}
	scanDetail := "bounded page over ordered integer groups"
	var dense *denseIntegerGroupRows
	if groupCount < minGroups {
		if suffix {
			return nil, false, nil
		}
		dense, groupCount, err = buildDenseIntegerGroupRows(env.ctx, rows, groupCol, plan.projs, minGroups)
		if err != nil || dense == nil {
			return nil, err != nil, err
		}
		scanDetail = "bounded page over dense integer groups"
	}
	keep := end
	pageSize := end - offset
	orderBy := plan.orderBy
	if suffix {
		keep = groupCount - offset
		pageSize = min(pageSize, keep)
		orderBy = reverseAggregateOrder(orderBy)
	}

	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/AGGREGATE", scanDetail)
		defer scanPhase.finish(-1)
	}
	positions := aggregateOrderProjections(plan)
	top := aggregatePageHeap{orderBy: orderBy, entries: make([]*aggregatePageEntry, 0, keep)}
	var entries aggregatePageEntries
	groups := newAggregateGroups(plan.projs, 1)
	var candidate *aggregatePageEntry
	accumulated := 0
	for start := 0; start < len(rows); {
		key := rows[start][groupCol]
		if dense != nil && dense.firstRow(key.(int)) != start+1 {
			start++
			continue
		}
		if candidate == nil {
			candidate = entries.next(len(positions), keep+1-len(top.entries))
			candidate.state = groups.arena.next()
		} else {
			// Only a candidate returned by the heap is safe to overwrite.
			candidate.state.reset()
		}
		state := candidate.state
		state.groupValues()[0] = key
		nextStart := start + 1
		if dense == nil {
			nextStart = start
			for nextStart < len(rows) && rows[nextStart][groupCol] == key {
				if nextStart&63 == 0 {
					if err := checkCtx(env.ctx); err != nil {
						return nil, true, err
					}
				}
				if err := accumulateSimpleAggregateState(env, source, rows[nextStart], state, plan.projs); err != nil {
					return nil, true, err
				}
				nextStart++
			}
		} else {
			// Links use one-based positions. Each chain preserves source row
			// order, and the outer scan visits chain heads in encounter order.
			for link := start + 1; link != 0; link = dense.nextRow(link) {
				if accumulated&63 == 0 {
					if err := checkCtx(env.ctx); err != nil {
						return nil, true, err
					}
				}
				if err := accumulateSimpleAggregateState(env, source, rows[link-1], state, plan.projs); err != nil {
					return nil, true, err
				}
				accumulated++
			}
		}
		candidate.position = start
		if suffix {
			// Reverse encounter ties without reversing input accumulation.
			candidate.position = len(rows) - 1 - start
		}
		for i, projection := range positions {
			candidate.keys[i] = aggregatePageKey(state, plan.projs, projection)
		}
		candidate = top.retain(candidate, keep)
		start = nextStart
	}
	scanPhase.finish(int64(groupCount))
	return projectBoundedGroupPage(env, plan, &top, pageSize, keep, suffix), true, nil
}

func projectBoundedGroupPage(env ExecEnv, plan *simpleAggregatePlan, top *aggregatePageHeap, pageSize, keep int, suffix bool) *ResultSet {
	var sortPhase *queryPhase
	if env.profile != nil {
		_, sortPhase = startQueryPhase(env, "SORT", "order retained aggregate states")
	}
	page := make([]*simpleAggregateState, pageSize)
	for i := range page {
		position := len(page) - 1 - i
		if suffix {
			position = i
		}
		page[position] = heap.Pop(top).(*aggregatePageEntry).state
	}
	sortPhase.finish(int64(keep))
	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "materialize aggregate results")
	}
	if plan.columns != nil {
		projectAggregateColumns(plan, page, nil)
		projectPhase.finish(int64(len(page)))
		return nil
	}
	result := simpleAggregateResultSet(plan.projs, plan.outputCols, page)
	projectPhase.finish(int64(len(result.Rows)))
	return result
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
