// Fast path for grouped aggregation: accumulate COUNT/SUM/AVG/MIN/MAX directly
// off stored rows in a single scan, instead of buffering each group's rows and
// re-scanning them once per aggregate expression.
//
// This also covers the ungrouped case (no GROUP BY at all, e.g. "SELECT
// COUNT(*) FROM t" or "SELECT SUM(x), AVG(y) FROM t WHERE ..."), which used to
// be excluded here and fall all the way back to the general path: resolveFromClause
// materializes a dual-key Row map for every row of the table via rowsFromTable
// before aggregation even begins, for a query shape that is arguably the most
// common one in SQL. The accumulator machinery below already treats "zero
// group-by columns" as one implicit group (see executeSimpleMultiGroupAggregate),
// so the only genuinely new piece is synthesizing that one group's output row
// when no input row matched — a whole-table aggregate must still return exactly
// one row over zero matching rows (COUNT(*) = 0, SUM/AVG/MIN/MAX = NULL),
// whereas a real "GROUP BY x" correctly returns zero rows in that case. See the
// identical contract and its rationale in processAggregateQuery (exec_group.go).
package engine

import (
	"container/heap"
	"context"
	"fmt"
	"math/big"
	"sort"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type simpleAggregatePlan struct {
	table        *storage.Table
	paged        *storage.PagedIndexBackend // table contains only the schema
	colIndex     map[string]int
	groupCols    []int
	groupExprs   []Expr
	groupKeyCols []int
	exprSlots    map[*FuncCall]int
	resultEvals  []simpleHavingEval
	where        Expr
	having       Expr
	havingEval   simpleHavingEval
	orderBy      []OrderItem
	limit        *int
	offset       *int
	projs        []simpleAggregateProjection
	outputCols   []string
	columns      *ColumnarResultSet
}

// aggKind identifies which aggregate a simpleAggregateProjection computes in
// the raw fast path. Kept as a small enum (rather than a string) so the hot
// per-row switch in executeSimpleAggregateFastPath stays branch-cheap.
type aggKind byte

const (
	aggGroupCol aggKind = iota
	aggCount
	aggCountDistinct
	aggSum
	aggAvg
	aggMin
	aggMax
)

type simpleAggregateProjection struct {
	name       string
	kind       aggKind
	argRight   bool // a JOIN argument bound to the right table
	arg        Expr // nil for the group-by column and for COUNT(*)
	filter     Expr
	filterEval func([]any) (bool, error)
	// argColumn is the resolved raw column index plus one, or zero when the
	// argument needs evaluation. It belongs to this table-bound plan only.
	argColumn  int
	argBinary  *aggregateBinaryArg
	argValue   rawValueEvaluator
	groupIndex int // only used by aggGroupCol
}

// simpleAggregateState accumulates one group's aggregates directly (SUM as a
// running integer/float/rational, MIN/MAX as a running best value) instead of
// buffering every matching row and re-scanning it once per aggregate
// expression, which is what the general (non-fast-path) GROUP BY evaluator
// does. sumRat/useRat mirror evalAggregateSumAvg's float->big.Rat promotion
// so SUM/AVG over DECIMAL/MONEY columns stays exact; they're left nil for
// groups that never see a decimal value, avoiding the allocation entirely
// for the common all-numeric case.
type simpleAggregateState struct {
	values    *aggregateStateValues
	position  int // position in the shared values block
	countBase int // index in the shared count span minus its first projection
	optional  *aggregateOptionalState
}

// Numeric COUNT/SUM/AVG groups need none of this state. Keeping the headers
// lazy saves 64 bytes per group on 64-bit hosts before backing allocations.
type aggregateOptionalState struct {
	sumRat   []*big.Rat
	useRat   []bool
	distinct []distinctCountSet
}

func executeSimpleAggregateFastPath(env ExecEnv, s *Select) (*ResultSet, bool, error) {
	plan, ok, err := buildSimpleAggregatePlan(env, s)
	if !ok || err != nil {
		return nil, ok, err
	}
	return executeSimpleAggregatePlan(env, plan)
}

func executeSimpleAggregatePlan(env ExecEnv, plan *simpleAggregatePlan) (*ResultSet, bool, error) {
	if rs, used, err := executeUnfilteredCount(env, plan); used || err != nil {
		return rs, used, err
	}
	if plan.paged != nil {
		return executePagedAggregate(env, plan)
	}
	if rs, used, err := executeConstraintMaximum(env, plan); used || err != nil {
		return rs, used, err
	}
	if index, ok := planIntegerIndexAggregate(plan); ok {
		return index.execute(env, plan)
	}

	var accessPhase *queryPhase
	if env.profile != nil {
		_, accessPhase = startQueryPhase(env, "PLAN/INDEX", "aggregate source access")
		defer accessPhase.finish(-1)
	}
	rawPlan, err := buildSimpleAggregateSourcePlan(env.ctx, plan)
	accessPhase.finish(0)
	if err != nil {
		return nil, true, err
	}
	column, err := narrowIntegerRange(env, rawPlan, true)
	if err != nil {
		return nil, true, err
	}
	if rs, used, err := executeOrderedIntegerAggregate(env, plan, rawPlan, column); used || err != nil {
		return rs, used, err
	}
	bindSimplePlanClock(rawPlan, env)
	for i := range plan.projs {
		if plan.projs[i].filter != nil {
			plan.projs[i].filterEval = buildRawClockFilter(rawPlan, plan.projs[i].filter)
		}
	}
	if rs, used, err := executeBoundedGroupPage(env, plan, rawPlan); used || err != nil {
		return rs, used, err
	}

	if cols, ops, ok := buildAggregateBatch(plan, rawPlan); ok {
		return executeAggregateBatches(env, plan, rawPlan, cols, ops)
	}

	if len(plan.groupCols) == 1 {
		return executeSimpleSingleGroupAggregate(env, plan, rawPlan)
	}
	return executeSimpleMultiGroupAggregate(env, plan, rawPlan)
}

// On a verified integer run every key is non-NULL. Its length and endpoints
// suffice for scalar counts and extrema, even when the range is empty.
func executeOrderedIntegerAggregate(env ExecEnv, plan *simpleAggregatePlan, source *simpleSelectPlan, column int) (*ResultSet, bool, error) {
	if len(plan.table.Rows) < minPhysicalOrderRows || len(plan.groupCols) != 0 || (plan.where != nil && column < 0) {
		return nil, false, nil
	}
	for _, proj := range plan.projs {
		if proj.filter != nil {
			return nil, false, nil
		}
		switch proj.kind {
		case aggCount:
			if _, literal := proj.arg.(*Literal); proj.arg == nil || literal {
				continue
			}
		case aggMin, aggMax:
		default:
			return nil, false, nil
		}
		if proj.argColumn == 0 || (column >= 0 && proj.argColumn-1 != column) {
			return nil, false, nil
		}
		column = proj.argColumn - 1
	}
	if plan.where == nil {
		order, err := physicalIntegerOrder(env, plan.table, column)
		if err != nil || order == integerOrderUnsorted {
			return nil, err != nil, err
		}
	}
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "AGGREGATE", "ordered integer range endpoints")
	}
	rows := simplePlanRows(source)
	state := newSimpleAggregateState(nil, plan.projs)
	for i, proj := range plan.projs {
		if len(rows) == 0 {
			break
		}
		switch proj.kind {
		case aggCount:
			if arg, ok := proj.arg.(*Literal); !ok || !isNull(arg.Val) {
				*state.countAt(i) = len(rows)
			}
		case aggMin:
			*state.minMaxAt(i) = rows[0][column]
		case aggMax:
			last := len(rows) - 1
			// Like updateMinMax, retain the first equal value's Go type.
			if last > 0 {
				maximum, _ := integerOperand(rows[last][column])
				previous, _ := integerOperand(rows[last-1][column])
				if previous == maximum {
					last = firstIntegerAtLeast(rows, column, maximum)
				}
			}
			*state.minMaxAt(i) = rows[last][column]
		}
	}
	phase.finish(1)
	rs, err := finalizeSimpleAggregateResultSet(env, plan, []*simpleAggregateState{state})
	return rs, true, err
}

// COUNT(*) and COUNT(literal) use the table cardinality. COUNT(NULL) is zero.
func tableCountEligible(plan *simpleAggregatePlan) bool {
	if plan.where != nil || len(plan.groupCols) != 0 {
		return false
	}
	for _, proj := range plan.projs {
		if proj.kind != aggCount || proj.filter != nil {
			return false
		}
		if _, literal := proj.arg.(*Literal); proj.arg != nil && !literal {
			return false
		}
	}
	return true
}

// Read the current cardinality on every execution. The normal finalizer
// retains HAVING and paging even when no data pages are needed.
func executeUnfilteredCount(env ExecEnv, plan *simpleAggregatePlan) (*ResultSet, bool, error) {
	if plan.paged == nil && plan.where == nil && len(plan.groupCols) == 0 && len(plan.projs) == 1 && plan.projs[0].kind == aggCountDistinct {
		return executeDenseIntegerDistinctCount(env, plan)
	}
	if !tableCountEligible(plan) {
		return nil, false, nil
	}
	if err := checkCtx(env.ctx); err != nil {
		return nil, true, err
	}
	count := len(plan.table.Rows)
	if plan.paged != nil {
		var err error
		count, err = plan.pagedRowCount(env.tenant)
		if err != nil {
			return nil, true, err
		}
	}
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "COUNT", "visible table cardinality")
	}
	state := newSimpleAggregateState(nil, plan.projs)
	for i, proj := range plan.projs {
		if arg, ok := proj.arg.(*Literal); !ok || !isNull(arg.Val) {
			*state.countAt(i) = count
		}
	}
	phase.finish(1)
	rs, err := finalizeSimpleAggregateResultSet(env, plan, []*simpleAggregateState{state})
	return rs, true, err
}

// The applications allocate IDs using SELECT MAX(id), then add one. Reuse
// an already-built constraint cache on append-heavy integer keys, without
// building an entire hash map just to answer a cold aggregate query.
func executeConstraintMaximum(env ExecEnv, plan *simpleAggregatePlan) (*ResultSet, bool, error) {
	if plan.where != nil || plan.having != nil || len(plan.groupCols) != 0 || len(plan.projs) != 1 {
		return nil, false, nil
	}
	proj := plan.projs[0]
	if proj.kind != aggMax || proj.argColumn == 0 || proj.filter != nil {
		return nil, false, nil
	}
	col := proj.argColumn - 1
	constraint := plan.table.Cols[col].Constraint
	if constraint != storage.PrimaryKey && constraint != storage.Unique {
		return nil, false, nil
	}
	cacheEnv := env
	var cachePhase *queryPhase
	if env.profile != nil {
		cacheEnv, cachePhase = startQueryPhase(env, "PLAN/INDEX", "constraint maximum cache lookup")
		defer cachePhase.finish(-1)
	}
	value, used, err := cachedConstraintMaximum(cacheEnv, plan.table, col)
	if !used || err != nil {
		cachePhase.finish(0)
		return nil, used, err
	}
	cachePhase.finish(1)
	state := newSimpleAggregateState(nil, plan.projs)
	*state.minMaxAt(0) = value
	rs, err := finalizeSimpleAggregateResultSet(env, plan, []*simpleAggregateState{state})
	return rs, true, err
}

func cachedConstraintMaximum(env ExecEnv, table *storage.Table, col int) (any, bool, error) {
	if err := checkCtx(env.ctx); err != nil {
		return nil, true, err
	}
	table.DerivedLock()
	defer table.DerivedUnlock()
	set := constraintIndexSetOf(table, false)
	if set == nil {
		return nil, false, nil
	}
	entry := set.cols[col]
	if entry == nil || entry.rowCount > len(table.Rows) {
		return nil, false, nil
	}
	extendConstraintIndex(table, col, entry)
	if entry.nonIntegerRows != 0 {
		return nil, false, nil
	}
	if !entry.maxKnown {
		var scanPhase *queryPhase
		if env.profile != nil {
			_, scanPhase = startQueryPhase(env, "SCAN/AGGREGATE", "populate cached maximum")
			defer scanPhase.finish(-1)
		}
		entry.maxKnown, entry.maxValue = true, nil
		for i, row := range table.Rows {
			if i&255 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					entry.maxKnown, entry.maxValue = false, nil
					return nil, true, err
				}
			}
			if col < len(row) {
				entry.observeMaximum(row[col], i)
			}
		}
		scanPhase.finish(1)
	}
	return entry.maxValue, true, nil
}

// buildSimpleAggregateSourcePlan is also used by EXPLAIN, so reported
// candidate access matches execution without running the aggregate itself.
func buildSimpleAggregateSourcePlan(ctx context.Context, plan *simpleAggregatePlan) (*simpleSelectPlan, error) {
	rawPlan := &simpleSelectPlan{table: plan.table, colIndex: plan.colIndex, where: plan.where, filter: buildRawFilter(plan.colIndex, plan.where)}
	resetSimplePlanAccess(rawPlan, len(plan.table.Rows))
	if err := selectSimplePlanIndexRows(ctx, rawPlan, plan.where); err != nil {
		return nil, err
	}
	// Aggregation still consumes stored rows after the candidate seek.
	rawPlan.coveringIndex = false
	return rawPlan, nil
}

func executeSimpleSingleGroupAggregate(env ExecEnv, plan *simpleAggregatePlan, rawPlan *simpleSelectPlan) (*ResultSet, bool, error) {
	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/AGGREGATE", "raw scalar accumulation")
		defer scanPhase.finish(-1)
	}
	groups := newAggregateGroups(plan.projs, len(plan.groupCols))
	groupValues := make([]any, len(plan.groupExprs))
	groupCache := make([]map[string]any, len(plan.groupExprs))
	rows := simplePlanRows(rawPlan)
	rowCount := len(rows)
	if rawPlan.rowIDs != nil {
		rowCount = len(rawPlan.rowIDs)
	}
	var singleState *simpleAggregateState
	if len(plan.groupCols) == 0 {
		singleState = groups.state(nil, nil)
	}
	needsFilter := rawPlan.where != nil && !rawPlan.filterFullyCovered
	for i := 0; i < rowCount; i++ {
		rowID := i
		if rawPlan.rowIDs != nil {
			rowID = rawPlan.rowIDs[i]
		}
		if rowID < 0 || rowID >= len(rows) {
			return nil, true, fmt.Errorf("index %q returned invalid row id %d", rawPlan.indexName, rowID)
		}
		raw := rows[rowID]
		// Check context cancellation every 64 rows to reduce channel-select overhead.
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		match := true
		if needsFilter {
			var err error
			if rawPlan.filter != nil {
				match, err = rawPlan.filter(raw)
			} else {
				match, err = evalRawWhere(rawPlan, raw)
			}
			if err != nil {
				return nil, true, err
			}
		}
		if !match {
			continue
		}

		var state *simpleAggregateState
		if singleState != nil {
			state = singleState
		} else if len(plan.groupExprs) == 0 {
			state = groups.state(raw, plan.groupCols)
		} else {
			var err error
			state, err = simpleAggregateGroupState(groupsStateArgs{groups: &groups, plan: plan, rawPlan: rawPlan, raw: raw, values: groupValues, cache: groupCache})
			if err != nil {
				return nil, true, err
			}
		}
		if err := accumulateSimpleAggregateState(env, rawPlan, raw, state, plan.projs); err != nil {
			return nil, true, err
		}
	}
	scanPhase.finish(int64(len(groups.order)))
	rs, err := finalizeSimpleAggregateResultSet(env, plan, groups.order)
	return rs, true, err
}

func executeSimpleMultiGroupAggregate(env ExecEnv, plan *simpleAggregatePlan, rawPlan *simpleSelectPlan) (*ResultSet, bool, error) {
	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/AGGREGATE", "raw scalar accumulation")
		defer scanPhase.finish(-1)
	}
	groups := newAggregateGroups(plan.projs, len(plan.groupCols))
	groupValues := make([]any, len(plan.groupExprs))
	groupCache := make([]map[string]any, len(plan.groupExprs))
	rows := simplePlanRows(rawPlan)
	rowCount := len(rows)
	if rawPlan.rowIDs != nil {
		rowCount = len(rawPlan.rowIDs)
	}
	needsFilter := rawPlan.where != nil && !rawPlan.filterFullyCovered
	for rowIdx := 0; rowIdx < rowCount; rowIdx++ {
		rowID := rowIdx
		if rawPlan.rowIDs != nil {
			rowID = rawPlan.rowIDs[rowIdx]
		}
		if rowID < 0 || rowID >= len(rows) {
			return nil, true, fmt.Errorf("index %q returned invalid row id %d", rawPlan.indexName, rowID)
		}
		raw := rows[rowID]
		if rowIdx&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		match := true
		if needsFilter {
			var err error
			if rawPlan.filter != nil {
				match, err = rawPlan.filter(raw)
			} else {
				match, err = evalRawWhere(rawPlan, raw)
			}
			if err != nil {
				return nil, true, err
			}
		}
		if !match {
			continue
		}

		var state *simpleAggregateState
		if len(plan.groupExprs) == 0 {
			state = groups.state(raw, plan.groupCols)
		} else {
			var err error
			state, err = simpleAggregateGroupState(groupsStateArgs{groups: &groups, plan: plan, rawPlan: rawPlan, raw: raw, values: groupValues, cache: groupCache})
			if err != nil {
				return nil, true, err
			}
		}
		if err := accumulateSimpleAggregateState(env, rawPlan, raw, state, plan.projs); err != nil {
			return nil, true, err
		}
	}
	// A whole-table aggregate (no GROUP BY) always produces exactly one row,
	// even over zero matching input rows: see the package doc comment and
	// processAggregateQuery's identical synthesis (exec_group.go). A real
	// "GROUP BY x" correctly produces zero rows here instead, which is why
	// this is conditioned on zero group-by columns specifically, not just an
	// empty result.
	if len(plan.groupCols) == 0 && len(groups.order) == 0 {
		groups.state(nil, nil)
	}
	scanPhase.finish(int64(len(groups.order)))
	rs, err := finalizeSimpleAggregateResultSet(env, plan, groups.order)
	return rs, true, err
}

func newSimpleAggregateState(groupValues []any, projs []simpleAggregateProjection) *simpleAggregateState {
	arena := newAggregateStateArena(projs, len(groupValues))
	single := new(struct {
		state  simpleAggregateState
		values aggregateStateValues
	})
	single.values = arena.allocateValues(1)
	copy(single.values.groups, groupValues)
	single.state.values = &single.values
	single.state.countBase = -arena.countStart
	return &single.state
}

func (state *simpleAggregateState) groupValues() []any {
	values := state.values
	start := state.position * values.groupWidth
	return values.groups[start : start+values.groupCount : start+values.groupWidth]
}

func (state *simpleAggregateState) sumAt(projection int) *sumAccumulator {
	values := state.values
	start := state.position * values.sumCount
	return &values.sums[start : start+values.sumCount][projection-values.sumStart]
}

func (state *simpleAggregateState) countValues() []int {
	values := state.values
	start := state.countBase + values.countStart
	return values.counts[start : start+values.countCount : start+values.countCount]
}

func (state *simpleAggregateState) countAt(projection int) *int {
	values := state.values
	column := projection - values.countStart
	if uint(column) >= uint(values.countCount) {
		panic("aggregate projection has no counter")
	}
	return &values.counts[state.countBase+projection]
}

func (state *simpleAggregateState) minMaxAt(projection int) *any {
	values := state.values
	start := state.position * values.groupWidth
	return &values.groups[start : start+values.groupWidth][values.groupCount+projection-values.minMaxStart]
}

func (state *simpleAggregateState) reset() {
	clear(state.countValues())
	values := state.values
	start := state.position * values.groupWidth
	clear(values.groups[start : start+values.groupWidth])
	start = state.position * values.sumCount
	clear(values.sums[start : start+values.sumCount])
	state.optional = nil
}

func (state *simpleAggregateState) addMinMax(projection int, kind aggKind, v any) {
	updateMinMax(state.minMaxAt(projection), kind, v)
}

func updateMinMax(best *any, kind aggKind, v any) bool {
	if v == nil {
		return false
	}
	if *best == nil {
		*best = v
		return true
	}
	cmp, err := compare(v, *best)
	if err == nil && ((kind == aggMin && cmp < 0) || (kind == aggMax && cmp > 0)) {
		*best = v
		return true
	}
	return false
}

// addSum accumulates one non-NULL SUM/AVG input for projection i. Integers
// stay exact (see sumAccumulator); a DECIMAL/MONEY value promotes the
// projection to an exact rational, mirroring evalAggregateSumAvg. Values of
// other types are ignored, as before.
func (state *simpleAggregateState) addSum(i int, v any, projections int) {
	count := state.countAt(i)
	if state.optional != nil && state.optional.useRat != nil && state.optional.useRat[i] {
		if r, ok := ratFromNumeric(v); ok {
			state.optional.sumRat[i].Add(state.optional.sumRat[i], r)
			*count++
			return
		}
	} else if state.sumAt(i).add(v) {
		*count++
		return
	}
	rv, ok := storage.DecimalFromAny(v)
	if !ok {
		return
	}
	if state.optional == nil {
		state.optional = &aggregateOptionalState{}
	}
	if state.optional.useRat == nil {
		state.optional.useRat = make([]bool, projections)
		state.optional.sumRat = make([]*big.Rat, projections)
	}
	if !state.optional.useRat[i] {
		// Migrate the exact integer/float total accumulated so far.
		state.optional.sumRat[i] = state.sumAt(i).rat()
		state.optional.useRat[i] = true
	}
	state.optional.sumRat[i].Add(state.optional.sumRat[i], new(big.Rat).Set(rv))
	*count++
}

func evalSimpleAggregateArg(rawPlan *simpleSelectPlan, raw []any, proj *simpleAggregateProjection) (any, error) {
	if proj.argColumn > 0 {
		col := proj.argColumn - 1
		if col >= len(raw) {
			return nil, fmt.Errorf("column %q is out of range", proj.arg.(*VarRef).Name)
		}
		return raw[col], nil
	}
	if proj.argValue != nil {
		return proj.argValue(raw)
	}
	return evalRawExpr(rawPlan, raw, proj.arg)
}

func accumulateSimpleAggregateState(env ExecEnv, rawPlan *simpleSelectPlan, raw []any, state *simpleAggregateState, projs []simpleAggregateProjection) error {
	for i := range projs {
		proj := &projs[i]
		if proj.filter != nil {
			match, err := proj.filterEval(raw)
			if err != nil {
				return err
			}
			if !match {
				continue
			}
		}
		switch proj.kind {
		case aggGroupCol:
			continue
		case aggCount:
			if proj.arg == nil {
				*state.countAt(i)++
				continue
			}
			v, err := evalSimpleAggregateArg(rawPlan, raw, proj)
			if err != nil {
				return err
			}
			if v != nil {
				*state.countAt(i)++
			}
		case aggCountDistinct:
			v, err := evalSimpleAggregateArg(rawPlan, raw, proj)
			if err != nil {
				return err
			}
			if v == nil {
				continue
			}
			if state.optional == nil {
				state.optional = &aggregateOptionalState{}
			}
			if state.optional.distinct == nil {
				state.optional.distinct = make([]distinctCountSet, len(projs))
			}
			if state.optional.distinct[i].add(v) {
				*state.countAt(i)++
			}
		case aggSum, aggAvg:
			if proj.argBinary != nil && proj.argBinary.accumulate(raw, state, i) {
				continue
			}
			v, err := evalSimpleAggregateArg(rawPlan, raw, proj)
			if err != nil {
				return err
			}
			if v == nil {
				continue
			}
			state.addSum(i, v, len(projs))
		case aggMin, aggMax:
			v, err := evalSimpleAggregateArg(rawPlan, raw, proj)
			if err != nil {
				return err
			}
			best := state.minMaxAt(i)
			if updateMinMax(best, proj.kind, v) && rawPlan.pagedSource != nil {
				*best = clonePagedValue(v)
			}
		}
	}
	return nil
}

// finalizeSimpleAggregateResultSet applies a supported HAVING expression to
// aggregate states before materializing result maps. This preserves the raw
// scan for common HAVING clauses such as COUNT(*) > 10 instead of falling
// back to rowsFromTable and allocating a Row map for every input row.
func finalizeSimpleAggregateResultSet(env ExecEnv, plan *simpleAggregatePlan, order []*simpleAggregateState) (*ResultSet, error) {
	if plan.having != nil {
		var havingPhase *queryPhase
		if env.profile != nil {
			_, havingPhase = startQueryPhase(env, "HAVING", "filter aggregate states")
			defer havingPhase.finish(-1)
		}
		kept := order[:0]
		for i, state := range order {
			if i&63 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return nil, err
				}
			}
			value, err := plan.havingEval(state)
			if err != nil {
				return nil, err
			}
			if toTri(value) == tvTrue {
				kept = append(kept, state)
			}
		}
		order = kept
		havingPhase.finish(int64(len(order)))
	}
	if plan.resultEvals != nil {
		result := &ResultSet{Cols: plan.outputCols, Rows: make([]Row, 0, len(order))}
		for _, state := range order {
			if err := checkCtx(env.ctx); err != nil {
				return nil, err
			}
			row := make(Row, len(plan.resultEvals))
			for i, eval := range plan.resultEvals {
				value, err := eval(state)
				if err != nil {
					return nil, err
				}
				putVal(row, plan.outputCols[i], value)
			}
			result.Rows = append(result.Rows, row)
		}
		if len(plan.orderBy) > 0 {
			result.Rows = applySortOrderWithLimit(plan.orderBy, result.Rows, plan.limit, plan.offset)
		}
		result.Rows = applyOffsetLimit(&Select{Limit: plan.limit, Offset: plan.offset}, result.Rows)
		return result, nil
	}
	orderBy := plan.orderBy
	if len(orderBy) > 0 && (plan.limit != nil || plan.offset != nil) && (plan.limit == nil || *plan.limit > 0) {
		start := 0
		if plan.offset != nil {
			start = max(*plan.offset, 0)
		}
		end := boundedLimitRows(plan.limit, plan.offset, len(order))
		// Match the regular top-N path's cutoff so large pages still sort
		// once rather than building a heap of nearly all groups.
		switch {
		case start >= end:
			order = order[:0]
			orderBy = nil
		case end < len(order) && end <= len(order)-len(order)/10:
			order = selectAggregatePage(env, plan, order, end)
			orderBy = nil
		case len(order)-start <= len(order)/2:
			order = selectAggregateSuffixPage(env, plan, order, start, end)
			orderBy = nil
		}
	}
	if len(plan.orderBy) == 0 {
		// Encounter order is already final. Page only after all aggregate
		// and HAVING expressions have been evaluated.
		start := 0
		if plan.offset != nil && *plan.offset > 0 {
			start = *plan.offset
		}
		if start > len(order) {
			order = order[:0]
		} else {
			order = order[start:]
			if plan.limit != nil && *plan.limit < len(order) {
				order = order[:*plan.limit]
			}
		}
	}
	var positions []int
	if plan.columns != nil && len(orderBy) > 0 {
		var sortPhase *queryPhase
		if env.profile != nil {
			_, sortPhase = startQueryPhase(env, "SORT", "order aggregate states")
		}
		positions = sortAggregateColumnPositions(plan, order)
		sortPhase.finish(int64(len(positions)))
	}
	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "materialize aggregate results")
	}
	if plan.columns != nil {
		projectAggregateColumns(plan, order, positions)
		projectPhase.finish(int64(plan.columns.RowCount))
		return nil, nil
	}
	result := simpleAggregateResultSet(plan.projs, plan.outputCols, order)
	projectPhase.finish(int64(len(result.Rows)))
	if len(orderBy) > 0 {
		var sortPhase *queryPhase
		if env.profile != nil {
			_, sortPhase = startQueryPhase(env, "SORT", "order aggregate results")
		}
		result.Rows = applySortOrderWithLimit(orderBy, result.Rows, plan.limit, plan.offset)
		sortPhase.finish(int64(len(result.Rows)))
		result.Rows = applyOffsetLimit(&Select{Limit: plan.limit, Offset: plan.offset}, result.Rows)
	}
	return result, nil
}

// selectAggregatePage orders projected keys before allocating row maps. The
// heaps store encounter positions so ties match the ordinary result sort.
func selectAggregatePage(env ExecEnv, plan *simpleAggregatePlan, order []*simpleAggregateState, keep int) []*simpleAggregateState {
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "SORT", "order aggregate states")
	}
	start := 0
	if plan.offset != nil {
		start = max(*plan.offset, 0)
	}
	var page []*simpleAggregateState
	if len(plan.orderBy) == 1 {
		page = selectAggregatePageSingle(plan, order, start, keep)
	} else {
		page = selectAggregatePageMulti(plan, order, start, keep)
	}
	phase.finish(int64(keep))
	return page
}

// Deep offsets can keep the smaller suffix rather than sorting and
// materializing the groups that precede the page.
func selectAggregateSuffixPage(env ExecEnv, plan *simpleAggregatePlan, order []*simpleAggregateState, start, end int) []*simpleAggregateState {
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "SORT", "order aggregate suffix")
	}
	reversed := reverseAggregateOrder(plan.orderBy)
	keep := len(order) - start
	top := aggregatePageHeap{orderBy: reversed, entries: make([]*aggregatePageEntry, 0, keep)}
	positions := aggregateOrderProjections(plan)
	var entries aggregatePageEntries
	var candidate *aggregatePageEntry
	for i, state := range order {
		if candidate == nil {
			candidate = entries.next(len(positions), keep+1-len(top.entries))
		}
		candidate.state = state
		// Reverse tie-breaking as well, without reordering the source slice.
		candidate.position = len(order) - 1 - i
		for j, projection := range positions {
			candidate.keys[j] = aggregatePageKey(state, plan.projs, projection)
		}
		candidate = top.retain(candidate, keep)
	}
	page := make([]*simpleAggregateState, end-start)
	for i := range page {
		// The worst reversed key is the next group in the original order.
		page[i] = heap.Pop(&top).(*aggregatePageEntry).state
	}
	phase.finish(int64(keep))
	return page
}

func aggregateOrderProjection(plan *simpleAggregatePlan, item OrderItem) int {
	column := strings.ToLower(item.Col)
	// As when writing a Row, the last occurrence of a duplicate alias wins.
	for i := len(plan.projs) - 1; i >= 0; i-- {
		if strings.ToLower(plan.projs[i].name) == column {
			return i
		}
	}
	return -1
}

func selectAggregatePageSingle(plan *simpleAggregatePlan, order []*simpleAggregateState, start, keep int) []*simpleAggregateState {
	sortBy := plan.orderBy[0]
	projection := aggregateOrderProjection(plan, sortBy)
	heap := orderedValueRowSingleHeap{desc: sortBy.Desc, nulls: sortBy.Nulls, items: make([]orderedValueRowSingle, 0, keep)}
	for i, state := range order {
		var key any
		if projection >= 0 {
			key = simpleAggregateProjectionValue(state, plan.projs[projection], projection)
		}
		heap.pushBounded(orderedValueRowSingle{key: key, idx: i}, keep)
	}
	sort.Sort(orderedValueRowsSingleAsc{desc: sortBy.Desc, nulls: sortBy.Nulls, items: heap.items})
	page := make([]*simpleAggregateState, keep-start)
	for i, item := range heap.items[start:] {
		page[i] = order[item.idx]
	}
	return page
}

func selectAggregatePageMulti(plan *simpleAggregatePlan, order []*simpleAggregateState, start, keep int) []*simpleAggregateState {
	projections := aggregateOrderProjections(plan)
	heap := orderedValueRowHeap{orderBy: plan.orderBy, items: make([]orderedValueRow, 0, keep)}
	arena := make([]any, 0, min(keep+1, rawKeyArenaChunkRows)*len(projections))
	var reusableKeys []any
	for i, state := range order {
		keys := reusableKeys
		if keys == nil {
			arena, keys = reserveKeySlots(arena, len(projections))
		}
		setAggregateOrderKeys(keys, plan.projs, projections, state)
		reusableKeys = heap.pushBounded(orderedValueRow{keys: keys, idx: i}, keep)
	}
	sort.Sort(orderedValueRowsAsc{orderBy: plan.orderBy, items: heap.items})
	page := make([]*simpleAggregateState, keep-start)
	for i, item := range heap.items[start:] {
		page[i] = order[item.idx]
	}
	return page
}

func aggregateOrderProjections(plan *simpleAggregatePlan) []int {
	projections := make([]int, len(plan.orderBy))
	for i, item := range plan.orderBy {
		projections[i] = aggregateOrderProjection(plan, item)
	}
	return projections
}

func setAggregateOrderKeys(keys []any, projs []simpleAggregateProjection, positions []int, state *simpleAggregateState) {
	for i, p := range positions {
		if p >= 0 {
			keys[i] = simpleAggregateProjectionValue(state, projs[p], p)
		}
	}
}

// simpleAggregateResultSet materializes one output Row per accumulated group.
// It takes projections/outputCols directly (rather than a *simpleAggregatePlan)
// so the join+aggregate fast path (exec_fastpath_join_aggregate.go) can share
// it too: that path accumulates simpleAggregateState the same way this file's
// single-table paths do, but its rows come from joined (left, right) pairs
// instead of plan.table.Rows, so it has no simpleAggregatePlan of its own.
func simpleAggregateResultSet(projs []simpleAggregateProjection, outputCols []string, order []*simpleAggregateState) *ResultSet {
	outRows := make([]Row, 0, len(order))
	for _, state := range order {
		out := make(Row, len(projs))
		for i, proj := range projs {
			putVal(out, proj.name, simpleAggregateProjectionValue(state, proj, i))
		}
		outRows = append(outRows, out)
	}
	return &ResultSet{Cols: outputCols, Rows: outRows}
}

func simpleAggregateProjectionValue(state *simpleAggregateState, proj simpleAggregateProjection, i int) any {
	switch proj.kind {
	case aggGroupCol:
		return state.groupValues()[proj.groupIndex]
	case aggCount, aggCountDistinct:
		return *state.countAt(i)
	case aggSum:
		// Match evalAggregateSumAvg: SUM over no non-NULL input values is
		// NULL, not the float accumulator's zero value. In particular this
		// keeps the raw aggregate fast paths consistent with PIVOT and the
		// general aggregate evaluator.
		if *state.countAt(i) == 0 {
			return nil
		}
		if state.optional != nil && state.optional.useRat != nil && state.optional.useRat[i] {
			return state.optional.sumRat[i]
		}
		return state.sumAt(i).sum()
	case aggAvg:
		count := *state.countAt(i)
		if count == 0 {
			return nil
		}
		if state.optional != nil && state.optional.useRat != nil && state.optional.useRat[i] {
			return new(big.Rat).Quo(state.optional.sumRat[i], big.NewRat(int64(count), 1))
		}
		return state.sumAt(i).average(count)
	case aggMin, aggMax:
		return *state.minMaxAt(i)
	}
	return nil
}

func simpleAggregateProjectionForFunc(plan *simpleAggregatePlan, fc *FuncCall) (int, bool) {
	if fc == nil || fc.Over != nil || (fc.Distinct && (fc.Name != "COUNT" || fc.Star)) {
		return 0, false
	}
	var kind aggKind
	switch fc.Name {
	case "COUNT":
		kind = aggCount
		if fc.Distinct {
			kind = aggCountDistinct
		}
		if fc.Star {
			if len(fc.Args) != 0 {
				return 0, false
			}
		} else if len(fc.Args) != 1 {
			return 0, false
		}
	case "SUM":
		kind = aggSum
	case "AVG":
		kind = aggAvg
	case "MIN":
		kind = aggMin
	case "MAX":
		kind = aggMax
	default:
		return 0, false
	}
	if kind != aggCount && (fc.Star || len(fc.Args) != 1) {
		return 0, false
	}
	var arg Expr
	if !fc.Star {
		arg = fc.Args[0]
	}
	for i, proj := range plan.projs {
		if proj.kind == kind && simpleAggregateArgumentsEqual(proj.arg, arg) && simpleAggregateArgumentsEqual(proj.filter, fc.Filter) {
			return i, true
		}
	}
	return 0, false
}

// simpleAggregateArgumentsEqual matches pure expression trees only. Function
// calls may be volatile and continue through the general aggregate path.
func simpleAggregateArgumentsEqual(left, right Expr) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	switch l := left.(type) {
	case *Unary:
		r, ok := right.(*Unary)
		return ok && l.Op == r.Op && simpleAggregateArgumentsEqual(l.Expr, r.Expr)
	case *Binary:
		r, ok := right.(*Binary)
		return ok && l.Op == r.Op && simpleAggregateArgumentsEqual(l.Left, r.Left) && simpleAggregateArgumentsEqual(l.Right, r.Right)
	case *IsNull:
		r, ok := right.(*IsNull)
		return ok && l.Negate == r.Negate && simpleAggregateArgumentsEqual(l.Expr, r.Expr)
	case *CaseExpr:
		r, ok := right.(*CaseExpr)
		if !ok || len(l.Whens) != len(r.Whens) || !simpleAggregateArgumentsEqual(l.Operand, r.Operand) || !simpleAggregateArgumentsEqual(l.Else, r.Else) {
			return false
		}
		for i, branch := range l.Whens {
			if !simpleAggregateArgumentsEqual(branch.When, r.Whens[i].When) || !simpleAggregateArgumentsEqual(branch.Then, r.Whens[i].Then) {
				return false
			}
		}
		return true

	case *VarRef:
		r, ok := right.(*VarRef)
		return ok && strings.EqualFold(l.Name, r.Name)
	case *Literal:
		r, ok := right.(*Literal)
		return ok && l.Parameter == r.Parameter && rawEqual(l.Val, r.Val)
	default:
		return false
	}
}

func buildSimpleAggregatePlan(env ExecEnv, s *Select) (*simpleAggregatePlan, bool, error) {
	// Trigger pseudo-columns require the general evaluator's ambient bindings.
	if env.triggerRow != nil {
		return nil, false, nil
	}
	if !simpleAggregateEligibleSelect(s) {
		return nil, false, nil
	}
	if !isSimpleRawPredicate(s.Where) {
		return nil, false, nil
	}

	var table *storage.Table
	var paged *storage.PagedIndexBackend
	var err error
	if env.db.IsReadOnly() {
		if schema, ok, err := env.db.PagedIndexMetadata(env.tenant, s.From.Table); err != nil {
			return nil, true, err
		} else if ok {
			table = schema
			paged = env.db.Backend().(*storage.PagedIndexBackend)
		}
	}
	if table == nil {
		table, err = env.db.Get(env.tenant, s.From.Table)
	}
	if err != nil {
		schema, name := splitObjectName(s.From.Table)
		if mv, ok := env.db.Catalog().GetMaterializedView(schema, name); ok {
			table, err = ensureMaterializedViewCache(env, s.From.Table, mv)
			if err != nil {
				return nil, true, err
			}
		} else if isCatalogViewSource(env, s.From.Table) {
			return nil, false, nil
		} else {
			return nil, true, err
		}
	}
	colIndex := simpleColumnIndex(table, aliasOr(s.From))
	groupCols := make([]int, len(s.GroupBy))
	groupPositions := make(map[int]int, len(s.GroupBy))
	hasGroupExpr := false
	for i, groupExpr := range s.GroupBy {
		groupRef, ok := groupExpr.(*VarRef)
		if !ok {
			if !simpleAggregateGroupExpr(groupExpr) {
				return nil, false, nil
			}
			groupCols[i] = -1
			hasGroupExpr = true
			continue
		}
		groupCol, ok := colIndex[strings.ToLower(groupRef.Name)]
		if !ok {
			return nil, true, unknownColumnErr(groupRef.Name, columnSuggestion(groupRef.Name, colIndex))
		}
		groupCols[i] = groupCol
		if _, exists := groupPositions[groupCol]; !exists {
			groupPositions[groupCol] = i
		}
	}

	var projs []simpleAggregateProjection
	var outputCols []string
	var resultEvals []simpleHavingEval
	var exprSlots map[*FuncCall]int
	if !hasGroupExpr {
		var hasAgg, eligible bool
		projs, outputCols, hasAgg, eligible, err = buildSimpleAggregateProjections(s, colIndex, groupPositions)
		if err != nil {
			return nil, true, err
		}
		if !eligible || !hasAgg {
			projs = nil
		}
	}
	if projs == nil {
		var ok bool
		projs, outputCols, resultEvals, exprSlots, ok = buildAggregateExpressionProjections(s, colIndex, groupCols, groupPositions)
		if !ok {
			return nil, false, nil
		}
	}

	// Grouping and HAVING precede projection in the general evaluator. Do not
	// eagerly evaluate potentially failing aggregate arguments on these new
	// paths before grouping finishes or HAVING has rejected a group.
	if resultEvals != nil && (hasGroupExpr || s.Having != nil) {
		for _, proj := range projs {
			if proj.filter != nil {
				return nil, false, nil
			}
			switch arg := proj.arg.(type) {
			case nil, *Literal:
			case *VarRef:
				if _, ok := colIndex[strings.ToLower(arg.Name)]; !ok {
					return nil, false, nil
				}
			default:
				return nil, false, nil
			}
		}
	}

	// Bind argument evaluation once per execution, keeping the direct-column
	// and unboxed SUM/AVG paths ahead of the general bound evaluator.
	// Unknown names and other expressions retain the evaluator's existing
	// error/lazy semantics.
	for i := range projs {
		if projs[i].kind == aggSum || projs[i].kind == aggAvg {
			projs[i].argBinary = buildAggregateBinaryArg(colIndex, projs[i].arg)
		}
		if ref, ok := projs[i].arg.(*VarRef); ok {
			key := ref.Lower
			if key == "" {
				key = strings.ToLower(ref.Name)
			}
			if col, found := colIndex[key]; found && col >= 0 {
				projs[i].argColumn = col + 1
			}
		}
		if projs[i].arg != nil && projs[i].argColumn == 0 && projs[i].argBinary == nil {
			switch projs[i].arg.(type) {
			case *Binary, *FuncCall, *CaseExpr, *BetweenExpr, *IsNull:
				projs[i].argValue = compileRawValue(colIndex, projs[i].arg)
			}
		}
	}
	plan := &simpleAggregatePlan{
		table:       table,
		paged:       paged,
		colIndex:    colIndex,
		groupCols:   groupCols,
		resultEvals: resultEvals,
		exprSlots:   exprSlots,
		where:       s.Where,
		having:      s.Having,
		orderBy:     s.OrderBy,
		limit:       s.Limit,
		offset:      s.Offset,
		projs:       projs,
		outputCols:  outputCols,
	}
	if hasGroupExpr {
		plan.groupExprs = s.GroupBy
		plan.groupKeyCols = make([]int, len(s.GroupBy))
		for i := range plan.groupKeyCols {
			plan.groupKeyCols[i] = i
		}
	}
	if plan.having != nil {
		plan.havingEval = compileSimpleHaving(plan, plan.having)
		if plan.havingEval == nil {
			return nil, false, nil
		}
	}
	return plan, true, nil
}

func simpleAggregateEligibleSelect(s *Select) bool {
	// len(s.GroupBy) > 0 admits a normal GROUP BY query; anyAggInSelect admits
	// the ungrouped whole-table aggregate case ("SELECT COUNT(*) FROM t", no
	// GROUP BY at all). buildSimpleAggregatePlan still requires hasAgg==true
	// regardless of which of these let a query through, so this is purely a
	// cheap pre-filter to skip attempting to build a plan for an ordinary
	// non-aggregate SELECT.
	if s.Distinct || len(s.DistinctOn) > 0 || len(s.CTEs) > 0 || len(s.Joins) > 0 ||
		s.Union != nil ||
		s.From.Table == "" || s.From.Subquery != nil || s.From.TableFunc != nil ||
		(len(s.GroupBy) == 0 && !anyAggInSelect(s.Projs)) ||
		s.reshapesRows() || isSQLiteSchemaTable(s.From.Table) {
		return false
	}
	return !isCatalogOrSysTableRef(s.From.Table)
}

func buildSimpleAggregateProjections(s *Select, colIndex map[string]int, groupPositions map[int]int) ([]simpleAggregateProjection, []string, bool, bool, error) {
	projs := make([]simpleAggregateProjection, 0, len(s.Projs))
	outputCols := make([]string, 0, len(s.Projs))
	hasAgg := false

	for i, it := range s.Projs {
		proj, name, isAgg, eligible, err := buildSimpleAggregateProjection(it, i, colIndex, groupPositions)
		if err != nil {
			return nil, nil, false, false, err
		}
		if !eligible {
			return nil, nil, false, false, nil
		}
		if isAgg {
			hasAgg = true
		}
		projs = append(projs, proj)
		outputCols = append(outputCols, name)
	}
	return projs, outputCols, hasAgg, true, nil
}

// simpleAggFuncKinds maps the aggregate function names supported by the raw
// GROUP BY fast path (executeSimpleAggregateFastPath) to their aggKind.
// SUM/AVG/MIN/MAX join COUNT here so simple single-table GROUP BY queries
// using any of these no longer fall back to the general row-map evaluator.
var simpleAggFuncKinds = map[string]aggKind{
	"SUM": aggSum,
	"AVG": aggAvg,
	"MIN": aggMin,
	"MAX": aggMax,
}

func buildSimpleAggregateProjection(it SelectItem, idx int, colIndex map[string]int, groupPositions map[int]int) (simpleAggregateProjection, string, bool, bool, error) {
	if it.Star {
		return simpleAggregateProjection{}, "", false, false, nil
	}
	name := projName(it, idx)
	if ref, ok := it.Expr.(*VarRef); ok {
		refCol, ok := colIndex[strings.ToLower(ref.Name)]
		if !ok {
			return simpleAggregateProjection{}, "", false, false, unknownColumnErr(ref.Name, columnSuggestion(ref.Name, colIndex))
		}
		groupIndex, grouped := groupPositions[refCol]
		if !grouped {
			return simpleAggregateProjection{}, "", false, false, nil
		}
		return simpleAggregateProjection{name: name, kind: aggGroupCol, groupIndex: groupIndex}, name, false, true, nil
	}

	fc, ok := it.Expr.(*FuncCall)
	if !ok || fc.Over != nil || !isSimpleRawPredicate(fc.Filter) || (fc.Distinct && (fc.Name != "COUNT" || fc.Star)) {
		return simpleAggregateProjection{}, "", false, false, nil
	}

	if fc.Name == "COUNT" {
		if fc.Star {
			return simpleAggregateProjection{name: name, kind: aggCount, filter: fc.Filter}, name, true, true, nil
		}
		if len(fc.Args) != 1 || !isSimpleRawExpr(fc.Args[0]) {
			return simpleAggregateProjection{}, "", false, false, nil
		}
		kind := aggCount
		if fc.Distinct {
			kind = aggCountDistinct
		}
		return simpleAggregateProjection{name: name, kind: kind, arg: fc.Args[0], filter: fc.Filter}, name, true, true, nil
	}

	if kind, ok := simpleAggFuncKinds[fc.Name]; ok {
		if fc.Star || len(fc.Args) != 1 || !isSimpleRawExpr(fc.Args[0]) {
			return simpleAggregateProjection{}, "", false, false, nil
		}
		return simpleAggregateProjection{name: name, kind: kind, arg: fc.Args[0], filter: fc.Filter}, name, true, true, nil
	}

	return simpleAggregateProjection{}, "", false, false, nil
}
