package engine

import (
	"cmp"
	"fmt"
	"math"
	"slices"
)

func (plan *simpleAggregatePlan) pagedRowCount(tenant string) (int, error) {
	n, err := plan.paged.TableRowCount(tenant, plan.table.Name)
	if err != nil {
		return 0, err
	}
	if n < 0 || n > math.MaxInt {
		return 0, fmt.Errorf("invalid row count %d for table %q", n, plan.table.Name)
	}
	return int(n), nil
}

func (plan *simpleAggregatePlan) pagedAggregateSource(tenant string) *simpleSelectPlan {
	access := &pagedSimpleSelectSource{tenant: tenant, table: plan.table.Name}
	source := &simpleSelectPlan{
		table: plan.table, colIndex: plan.colIndex, where: plan.where,
		pagedSource: access, scanType: "PAGED TABLE SCAN",
	}
	if tableCountEligible(plan) {
		source.scanType = "PAGED CATALOG COUNT"
	} else if plan.where != nil {
		if idx, values, residual := selectSecondaryIndex(plan.table, plan.colIndex, plan.where); idx != nil && len(values) == len(idx.Columns) {
			access.setPoint(source, idx, values, residual)
		} else if r, ok := selectRangeIndexWithBounds(plan.table, plan.colIndex, plan.where, pagedSQLRangeBounds); ok {
			access.setRange(source, r)
		}
		// All aggregate inputs are read from the table after the seek.
		source.coveringIndex = false
	}
	return source
}

func (plan *simpleAggregatePlan) pagedAggregateColumns() []bool {
	exprs := []Expr{plan.where}
	exprs = append(exprs, plan.groupExprs...)
	for _, proj := range plan.projs {
		exprs = append(exprs, proj.arg, proj.filter)
	}
	used := pagedReadColumns(plan.colIndex, len(plan.table.Cols), exprs...)
	if used != nil {
		// Plain GROUP BY columns have positions but no expression tree.
		for _, col := range plan.groupCols {
			if col >= 0 {
				used[col] = true
			}
		}
	}
	return used
}

// Sorting individual batches would change the order of sums and groups.
// Collect a selective range in at most 8 KiB. If it does not fit, discard
// the IDs before any rows are consumed and scan in table order instead.
func (plan *simpleAggregatePlan) visitPagedRows(env ExecEnv, source *pagedSimpleSelectSource, visit func(int, []any) (bool, error)) error {
	columns := plan.pagedAggregateColumns()
	if source.indexName != "" {
		cursor, err := source.openCursor(env.db)
		if err != nil {
			return err
		}
		var buffer [1024]int64
		n := 0
		for !cursor.Done() && n < len(buffer) {
			if err := checkCtx(env.ctx); err != nil {
				return err
			}
			ids, err := cursor.NextRowIDs(buffer[n:])
			if err != nil {
				return err
			}
			n += len(ids)
		}
		if cursor.Done() {
			ids := buffer[:n]
			slices.Sort(ids)
			return plan.paged.VisitProjectedRows(env.ctx, source.tenant, source.table, ids, columns, visit)
		}
	}
	return plan.paged.ScanProjectedRows(env.ctx, source.tenant, source.table, columns, visit)
}

// Visit rows in physical order to preserve floating-point sums and group
// encounter order. Only aggregate state survives a visit, including the
// borrowed bytes of group keys and any winning MIN or MAX values.
func executePagedAggregate(env ExecEnv, plan *simpleAggregatePlan) (*ResultSet, bool, error) {
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "SCAN/FILTER/AGGREGATE", "paged table aggregation")
		defer phase.finish(-1)
	}
	source := plan.pagedAggregateSource(env.tenant)
	source.now = envNow(env)
	source.ctx, source.statementCache = env.ctx, env.subqueryCache
	if plan.where != nil {
		source.filter = buildRawClockFilter(source, plan.where)
	}
	for i := range plan.projs {
		if filter := plan.projs[i].filter; filter != nil {
			plan.projs[i].filterEval = buildRawClockFilter(source, filter)
		}
	}
	if rs, ok, err := executePagedGroupPage(env, plan, source, phase); ok || err != nil {
		return rs, true, err
	}
	groups := newAggregateGroups(plan.projs, len(plan.groupCols))
	if len(plan.groupCols) == 0 {
		// A scalar aggregate produces one group even over an empty scan.
		groups.state(nil, nil)
	}
	args := groupsStateArgs{
		groups: &groups, plan: plan, rawPlan: source,
		values: make([]any, len(plan.groupExprs)), cache: make([]map[string]any, len(plan.groupExprs)),
	}
	err := plan.visitPagedRows(env, source.pagedSource, func(_ int, row []any) (bool, error) {
		if plan.where != nil {
			match, err := evalRawWhere(source, row)
			if err != nil || !match {
				return err == nil, err
			}
		}
		args.raw = row
		before := len(groups.order)
		state, err := simpleAggregateGroupState(args)
		if err != nil {
			return false, err
		}
		if len(groups.order) != before {
			keys := state.groupValues()
			for i, value := range keys {
				keys[i] = clonePagedValue(value)
			}
		}
		err = accumulateSimpleAggregateState(env, source, row, state, plan.projs)
		return err == nil, err
	})
	if err != nil {
		return nil, true, err
	}
	phase.finish(int64(len(groups.order)))
	rs, err := finalizeSimpleAggregateResultSet(env, plan, groups.order)
	return rs, true, err
}

// For monotone keys each run is a complete group. Rank a run as soon as
// the key changes, reusing discarded states. If the order ever reverses,
// restart with the general group map before publishing any results.
func executePagedGroupPage(env ExecEnv, plan *simpleAggregatePlan, source *simpleSelectPlan, phase *queryPhase) (*ResultSet, bool, error) {
	if len(plan.groupCols) != 1 || len(plan.groupExprs) != 0 || plan.where != nil ||
		plan.having != nil || plan.resultEvals != nil || len(plan.orderBy) == 0 || plan.limit == nil || *plan.limit <= 0 {
		return nil, false, nil
	}
	for _, proj := range plan.projs {
		// A restart must never evaluate a user expression twice.
		if proj.filter != nil || (proj.arg != nil && proj.argColumn == 0) {
			return nil, false, nil
		}
	}
	keep := boundedLimitRows(plan.limit, plan.offset, math.MaxInt)
	positions := aggregateOrderProjections(plan)
	top := aggregatePageHeap{orderBy: plan.orderBy}
	arena := newAggregateStateArena(plan.projs, 1)
	var entries aggregatePageEntries
	var current *aggregatePageEntry
	rank := func() {
		for i, pos := range positions {
			current.keys[i] = aggregatePageKey(current.state, plan.projs, pos)
		}
		current = top.retain(current, keep)
	}
	ordered := true
	direction, groups := 0, 0
	err := plan.visitPagedRows(env, source.pagedSource, func(_ int, row []any) (bool, error) {
		key := row[plan.groupCols[0]]
		previous := key
		if current != nil {
			previous = current.state.groupValues()[0]
		}
		order, ok := pagedGroupKeyOrder(previous, key)
		if !ok || (order != 0 && direction != 0 && order != direction) {
			ordered = false
			return false, nil
		}
		if current == nil || order != 0 {
			if current != nil {
				direction = order
				rank()
			}
			if current == nil {
				current = entries.next(len(positions), max(1, keep-top.Len()))
				current.state = arena.next()
			} else {
				current.state.reset()
			}
			current.state.groupValues()[0] = key
			current.position = groups
			groups++
		}
		err := accumulateSimpleAggregateState(env, source, row, current.state, plan.projs)
		return err == nil, err
	})
	if err != nil || !ordered {
		return nil, false, err
	}
	if current != nil {
		rank()
	}
	phase.finish(int64(groups))
	size := top.Len()
	if plan.offset != nil {
		size -= min(size, max(0, *plan.offset))
	}
	return projectBoundedGroupPage(env, plan, &top, size, top.Len(), false), true, nil
}

// The ordering must separate every pair of distinct GROUP BY keys. SQL
// comparison alone can conflate different numeric representations.
func pagedGroupKeyOrder(a, b any) (int, bool) {
	switch x := a.(type) {
	case int:
		y, ok := b.(int)
		return cmp.Compare(x, y), ok
	case int64:
		y, ok := b.(int64)
		return cmp.Compare(x, y), ok
	case float64:
		y, ok := b.(float64)
		// GROUP BY coalesces NaNs and distinguishes signed zeros.
		if x == 0 && y == 0 {
			return cmp.Compare(math.Float64bits(y), math.Float64bits(x)), ok
		}
		return cmp.Compare(x, y), ok
	case string:
		y, ok := b.(string)
		return cmp.Compare(x, y), ok
	default:
		return 0, false
	}
}
