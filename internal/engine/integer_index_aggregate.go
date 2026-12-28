package engine

import (
	"fmt"
	"slices"
)

type integerIndexAggregate struct {
	integerIndexWindow
	count, minimum, maximum bool
}

// Scalar counts and extrema can use the same exact window as ordered pages.
// COUNT(*) needs all rows, while MIN, MAX and COUNT(column) ignore NULL keys.
func planIntegerIndexAggregate(plan *simpleAggregatePlan) (integerIndexAggregate, bool) {
	var a integerIndexAggregate
	if len(plan.groupCols) != 0 || len(plan.table.Indexes) == 0 {
		return a, false
	}
	column := -1
	countAll := false
	for _, p := range plan.projs {
		if p.filter != nil {
			return a, false
		}
		switch p.kind {
		case aggCount:
			a.count = true
			if _, literal := p.arg.(*Literal); p.arg == nil || literal {
				countAll = true
				continue
			}
		case aggMin:
			a.minimum = true
		case aggMax:
			a.maximum = true
		default:
			return a, false
		}
		if p.argColumn == 0 || column >= 0 && p.argColumn-1 != column {
			return a, false
		}
		column = p.argColumn - 1
	}
	if column < 0 && plan.where == nil {
		return a, false
	}
	mode := windowNonNullAggregate
	if countAll {
		mode = windowAggregate
	}
	window, ok := findIntegerIndexWindow(plan.table, plan.colIndex, plan.where, column, mode)
	a.integerIndexWindow = window
	return a, ok
}

func (a integerIndexAggregate) execute(env ExecEnv, plan *simpleAggregatePlan) (*ResultSet, bool, error) {
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "AGGREGATE", "integer index postings")
		defer phase.finish(-1)
	}
	first, last, count := -1, -1, 0
	// Use the first table row at either endpoint, even for DESC. Equal
	// integers can have different Go representations (int and int64).
	firstID := func(ids []int, sorted bool) int {
		if sorted {
			return ids[0]
		}
		return slices.Min(ids)
	}
	if a.count || a.minimum {
		var tail []int
		var ordered bool
		err := a.Visit(env.ctx, false, func(ids []int, sorted bool) bool {
			if a.minimum && first < 0 {
				first = firstID(ids, sorted)
			}
			count += len(ids)
			if a.maximum && a.count {
				tail, ordered = ids, sorted
			}
			return a.count
		})
		if err != nil {
			return nil, true, err
		}
		if len(tail) != 0 {
			last = firstID(tail, ordered)
		}
	}
	if a.maximum && !a.count {
		if err := a.Visit(env.ctx, true, func(ids []int, sorted bool) bool {
			last = firstID(ids, sorted)
			return false
		}); err != nil {
			return nil, true, err
		}
	}
	rows := plan.table.Rows
	for _, id := range [...]int{first, last} {
		if id != -1 && (id < 0 || id >= len(rows) || a.column >= len(rows[id])) {
			return nil, true, fmt.Errorf("index %q returned invalid row %d", a.Index.Name, id)
		}
	}
	state := newSimpleAggregateState(nil, plan.projs)
	for i, p := range plan.projs {
		switch p.kind {
		case aggCount:
			if arg, ok := p.arg.(*Literal); !ok || !isNull(arg.Val) {
				*state.countAt(i) = count
			}
		case aggMin:
			if first >= 0 {
				*state.minMaxAt(i) = rows[first][a.column]
			}
		case aggMax:
			if last >= 0 {
				*state.minMaxAt(i) = rows[last][a.column]
			}
		}
	}
	phase.finish(1)
	rs, err := finalizeSimpleAggregateResultSet(env, plan, []*simpleAggregateState{state})
	return rs, true, err
}
