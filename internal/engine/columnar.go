package engine

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ColumnarResultSet stores one positional value slice per output column.
// Values[column][row] addresses a cell; NULL is nil. Cols preserves the same
// names and order as ResultSet. RowCount is explicit for zero-column results.
// The slices belong to the caller and are never pooled or reused by execution.
// As with ResultSet, nested cell values (e.g. BLOBs) are not deep-copied.
// This is a compact result format, not an Arrow buffer or a disk storage mode.
type ColumnarResultSet struct {
	Cols     []string
	Values   [][]any
	RowCount int
}

// ExecuteColumnar executes a SELECT with the usual authorization, statement
// locking and SQL semantics. Simple unordered scans, eligible grouped
// aggregates, and eligible ordered selects, windows and equi-joins can write
// into columns.
// Other SELECT shapes transpose the ordinary executor's final result.
// Non-SELECT statements are rejected without executing them.
func ExecuteColumnar(ctx context.Context, db *storage.DB, tenant string, stmt Statement) (*ColumnarResultSet, error) {
	if _, ok := stmt.(*Select); !ok {
		return nil, fmt.Errorf("columnar results require a SELECT statement")
	}
	result := &ColumnarResultSet{}
	if _, err := executeStatementWithColumns(ctx, db, tenant, stmt, result); err != nil {
		return nil, err
	}
	return result, nil
}

func columnarFromRows(rs *ResultSet) ColumnarResultSet {
	result := newColumnarResult(rs.Cols, len(rs.Rows))
	for _, row := range rs.Rows {
		for c, name := range rs.Cols {
			v, _ := getVal(row, name)
			result.Values[c] = append(result.Values[c], v)
		}
	}
	result.RowCount = len(rs.Rows)
	return result
}

func newColumnarResult(cols []string, capacity int) ColumnarResultSet {
	result := ColumnarResultSet{Cols: append([]string(nil), cols...), Values: make([][]any, len(cols))}
	for c := range result.Values {
		result.Values[c] = make([]any, 0, capacity)
	}
	return result
}

// SelectForOrderedColumns reports supported ORDER BY shapes that can write
// column references and document fields directly into result columns.
func SelectForOrderedColumns(s *Select) bool {
	if s == nil || s.Distinct || !simpleSelectEligible(s) {
		return false
	}
	unpaged := len(s.OrderBy) != 0 && s.Limit == nil && s.Offset == nil
	page := len(s.OrderBy) != 0 && s.Limit != nil && *s.Limit > 0
	if !unpaged && !page {
		return false
	}
	for _, projection := range s.Projs {
		if projection.Star {
			// A single-table star expands to positional columns. The
			// executor still checks the expanded names for collisions.
			return len(s.Projs) == 1 && projection.Alias == ""
		}
		if _, ok := projection.Expr.(*VarRef); ok {
			continue
		}
		if _, _, ok := documentFieldArgs(projection.Expr); !ok {
			return false
		}
	}
	return true
}

func columnarProjections(projs []simpleProjection, allowCompiled bool) bool {
	for _, projection := range projs {
		if (projection.colIdx < 0 && (!allowCompiled || projection.value == nil)) || projection.altKey != "" {
			return false
		}
	}
	return distinctProjectionsSafe(projs)
}

// executeSimpleColumnarAggregate writes finalized groups directly to positional
// result columns when their projections have unique names. Plans that need
// expression projection or last-wins aliases retain the row finalizer.
func executeSimpleColumnarAggregate(env ExecEnv, s *Select, out *ColumnarResultSet) (*ResultSet, bool, error) {
	if len(s.GroupBy) == 0 {
		return nil, false, nil
	}
	plan, handled, err := buildSimpleAggregatePlan(env, s)
	if !handled || err != nil {
		return nil, handled, err
	}
	if plan.resultEvals == nil && (plan.limit == nil || *plan.limit >= 0) && uniqueAggregateNames(plan.projs) {
		plan.columns = out
	}
	return executeSimpleAggregatePlan(env, plan)
}

// sortAggregateColumnPositions evaluates each sort key once. Encounter order
// breaks ties just as in the Row sorter.
func sortAggregateColumnPositions(plan *simpleAggregatePlan, states []*simpleAggregateState) []int {
	start := 0
	if plan.offset != nil {
		start = min(max(*plan.offset, 0), len(states))
	}
	end := boundedLimitRows(plan.limit, plan.offset, len(states))
	if start == end {
		return []int{}
	}

	width := len(plan.orderBy)
	projections := aggregateOrderProjections(plan)
	keys := make([]any, len(states)*width)
	positions := make([]int, len(states))
	for i, state := range states {
		positions[i] = i
		setAggregateOrderKeys(keys[i*width:(i+1)*width], plan.projs, projections, state)
	}
	slices.SortFunc(positions, func(a, b int) int {
		left, right := keys[a*width:], keys[b*width:]
		for i, item := range plan.orderBy {
			if cmp := compareOrderedValueNulls(left[i], right[i], item.Desc, item.Nulls); cmp != 0 {
				return cmp
			}
		}
		return a - b
	})
	return positions[start:end]
}

func projectAggregateColumns(plan *simpleAggregatePlan, states []*simpleAggregateState, positions []int) {
	count := len(states)
	if positions != nil {
		count = len(positions)
	}
	result := newColumnarResult(plan.outputCols, count)
	for i, proj := range plan.projs {
		values := result.Values[i]
		if positions == nil {
			for _, state := range states {
				values = append(values, simpleAggregateProjectionValue(state, proj, i))
			}
		} else {
			for _, position := range positions {
				values = append(values, simpleAggregateProjectionValue(states[position], proj, i))
			}
		}
		result.Values[i] = values
	}
	result.RowCount = count
	*plan.columns = result
}

func uniqueAggregateNames(projections []simpleAggregateProjection) bool {
	seen := make(map[string]struct{}, len(projections))
	for _, projection := range projections {
		name := strings.ToLower(projection.name)
		if _, exists := seen[name]; exists {
			return false
		}
		seen[name] = struct{}{}
	}
	return true
}

func executeSimpleColumnarSelect(env ExecEnv, s *Select, out *ColumnarResultSet) (bool, error) {
	if !streamableSimpleSelect(s) {
		return false, nil
	}
	plan, handled, err := buildSimpleSelectPlan(env, s)
	if !handled || err != nil {
		return handled, err
	}
	// Colliding aliases have Row-map overwrite semantics. Use the existing
	// materializer for those queries so both APIs expose identical values.
	if !distinctProjectionsSafe(plan.projs) {
		return false, nil
	}
	for i, p := range plan.projs {
		for j, other := range plan.projs {
			if i != j && p.key == other.altKey {
				return false, nil
			}
		}
	}
	if plan.limit != nil && *plan.limit == 0 {
		*out = newColumnarResult(plan.outputCols, 0)
		return true, nil
	}
	if plan.pagedSource != nil {
		if err := readPagedSelect(env, plan); err != nil {
			return true, err
		}
	}
	if _, err := narrowIntegerRange(env, plan, true); err != nil {
		return true, err
	}
	rows := simplePlanRows(plan)
	n := len(rows)
	if plan.where == nil && plan.rowIDs == nil && (plan.limit == nil || *plan.limit >= 0) &&
		columnarProjections(plan.projs, false) {
		if n > 0 {
			if err := checkCtx(env.ctx); err != nil {
				return true, err
			}
		}
		end := boundedLimitRows(plan.limit, plan.offset, n)
		start := 0
		if plan.offset != nil {
			start = min(max(*plan.offset, 0), n)
		}
		return true, projectSequentialRawColumns(env.ctx, plan, rows, out, start, 1, end-start)
	}
	if plan.rowIDs != nil {
		n = len(plan.rowIDs)
	}
	capacity := simpleSelectInitialCap(plan)
	if plan.limit != nil && *plan.limit >= 0 {
		capacity = min(capacity, *plan.limit)
	}
	capacityHint := capacity
	if plan.where != nil && !plan.filterFullyCovered {
		capacity = min(capacity, 64)
	}
	*out = newColumnarResult(plan.outputCols, capacity)
	offset := 0
	if plan.offset != nil && *plan.offset > 0 {
		offset = *plan.offset
	}
	start := 0
	if plan.where == nil && plan.rowIDs == nil {
		// Match the unfiltered Row path: skipped projections are not evaluated.
		if n > 0 {
			if err := checkCtx(env.ctx); err != nil {
				return true, err
			}
		}
		start, offset = min(offset, n), 0
	}
	var skippedValues []any
	if offset > 0 {
		skippedValues = make([]any, len(plan.projs))
	}
	for i := start; i < n; i++ {
		if (i-start)&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return true, err
			}
		}
		id := i
		if plan.rowIDs != nil {
			id = plan.rowIDs[i]
		}
		if id < 0 || id >= len(rows) {
			return true, fmt.Errorf("index %q returned invalid row id %d", plan.indexName, id)
		}
		match := plan.where == nil || plan.filterFullyCovered
		if !match {
			if plan.filter != nil {
				match, err = plan.filter(rows[id])
			} else {
				match, err = evalRawWhere(plan, rows[id])
			}
			if err != nil {
				return true, err
			}
		}
		if !match {
			continue
		}
		if offset > 0 {
			if err := projectRawValues(plan, rows[id], skippedValues); err != nil {
				return true, err
			}
			offset--
			continue
		}
		// Explicit geometric growth avoids repeatedly copying large interface
		// arrays under append's more conservative growth rule. Bound the target
		// by remaining candidates and LIMIT; a sparse tail cannot produce more
		// rows than remain in the source. All columns always have equal length.
		if len(out.Values) > 0 && len(out.Values[0]) == cap(out.Values[0]) {
			additional := min(max(out.RowCount, 64), n-i)
			if plan.limit != nil {
				additional = min(additional, *plan.limit-out.RowCount)
			}
			for c := range out.Values {
				out.Values[c] = slices.Grow(out.Values[c], additional)
			}
		}
		if err := appendColumnarRow(plan, rows[id], out); err != nil {
			return true, err
		}
		out.RowCount++
		if out.RowCount == 64 && i-start < 128 && capacityHint > 64 {
			for c := range out.Values {
				out.Values[c] = slices.Grow(out.Values[c], capacityHint-len(out.Values[c]))
			}
		}
		if plan.limit != nil && out.RowCount >= *plan.limit {
			break
		}
	}
	return true, nil
}

// Project a known-size page. Work on small
// blocks so copying one output column at a time keeps the source rows hot.
func projectSequentialRawColumns(ctx context.Context, plan *simpleSelectPlan, rows [][]any, out *ColumnarResultSet, first, step, count int) error {
	result := newColumnarResult(plan.outputCols, count)
	for c := range result.Values {
		result.Values[c] = result.Values[c][:count]
	}
	for start := 0; start < count; start += 64 {
		if start > 0 {
			if err := checkCtx(ctx); err != nil {
				return err
			}
		}
		end := min(start+64, count)
		for c, projection := range plan.projs {
			values := result.Values[c][start:end]
			row := first + start*step
			if projection.colIdx < 0 {
				for i := range values {
					v, err := evalRawProjection(plan, rows[row], projection)
					if err != nil {
						return err
					}
					values[i] = v
					row += step
				}
				continue
			}
			for i := range values {
				values[i] = rows[row][projection.colIdx]
				row += step
			}
		}
	}
	result.RowCount = count
	*out = result
	return nil
}

// Evaluate projections in the same order as projectRawValues/projectRawRow,
// but write directly into the caller-owned columns without a scratch value
// slice and a second pass. A partial row on error is never returned to callers.
func appendColumnarRow(plan *simpleSelectPlan, raw []any, out *ColumnarResultSet) error {
	for c, p := range plan.projs {
		var v any
		if p.colIdx >= 0 {
			v = raw[p.colIdx]
		} else {
			var err error
			v, err = evalRawProjection(plan, raw, p)
			if err != nil {
				return err
			}
		}
		out.Values[c] = append(out.Values[c], v)
	}
	return nil
}
