// Accumulate single-column groups over a two-table equi-join directly from
// stored rows. Ranked pages can use the same path when the probe order and
// key equality agree with the materialized hash join.
package engine

import (
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// simpleJoinAggregatePlan combines a two-table equi-join plan with a single
// group-by column (resolved to a side+index, exactly like a direct-column
// simpleProjection) and the aggregate projections to accumulate per group.
type simpleJoinAggregatePlan struct {
	join               *simpleJoinPlan
	leftStructVersion  int
	rightStructVersion int
	groupSide          int // 0 = left table column, 1 = right table column
	groupCol           int // column index within that side
	projs              []simpleAggregateProjection
	outputCols         []string
}

func executeSimpleJoinAggregateFastPath(env ExecEnv, s *Select) (*ResultSet, bool, error) {
	plan, ok, err := buildSimpleJoinAggregatePlan(env, s)
	if !ok || err != nil {
		return nil, ok, err
	}
	ranked := len(s.OrderBy) > 0
	if ranked {
		ok, err := canRankSimpleJoinAggregate(env, plan.join)
		if !ok || err != nil {
			return nil, ok, err
		}
	}

	var lookupPhase *queryPhase
	if env.profile != nil {
		_, lookupPhase = startQueryPhase(env, "JOIN LOOKUP", "build or reuse right hash index; distinct keys")
		defer lookupPhase.finish(-1)
	}
	rightByKey, err := plan.join.rightRowsByKey()
	if err != nil {
		return nil, true, err
	}
	lookupPhase.finish(int64(len(rightByKey.byKey)))
	if !ranked && simpleJoinAggregateCountStarOnly(plan) {
		return executeSimpleJoinCountStarFastPath(env, plan, rightByKey)
	}

	var probePhase *queryPhase
	if env.profile != nil {
		_, probePhase = startQueryPhase(env, "JOIN PROBE/FILTER/AGGREGATE", "raw equi-join accumulation")
		defer probePhase.finish(-1)
	}
	groups := newAggregateGroups(plan.projs, 1)
	groupCols := [1]int{plan.groupCol}
	for i, left := range plan.join.left.Rows {
		// Check context cancellation every 64 rows to reduce channel-select overhead.
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		if plan.join.leftFilter != nil {
			match, err := plan.join.leftFilter(left)
			if err != nil {
				return nil, true, err
			}
			if !match {
				continue
			}
		}
		leftKeyVal := left[plan.join.leftKey]
		if leftKeyVal == nil {
			continue
		}
		for rowID := rightByKey.first(comparableKeyPart(leftKeyVal)); rowID != 0; rowID = rightByKey.after(rowID) {
			right := rightByKey.rows[rowID-1]
			match, err := evalJoinRawWhere(plan.join, left, right)
			if err != nil {
				return nil, true, err
			}
			if !match {
				continue
			}

			groupRow := left
			if plan.groupSide == 1 {
				groupRow = right
			}
			state := groups.state(groupRow, groupCols[:])
			if err := accumulateSimpleJoinAggregateState(plan.join, left, right, state, plan.projs); err != nil {
				return nil, true, err
			}
		}
	}

	probePhase.finish(int64(len(groups.order)))
	if ranked {
		result, err := finalizeSimpleAggregateResultSet(env, &simpleAggregatePlan{
			projs:      plan.projs,
			outputCols: plan.outputCols,
			orderBy:    s.OrderBy,
			limit:      s.Limit,
			offset:     s.Offset,
		}, groups.order)
		return result, true, err
	}
	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "materialize join aggregate results")
	}
	result := simpleAggregateResultSet(plan.projs, plan.outputCols, groups.order)
	projectPhase.finish(int64(len(result.Rows)))
	return result, true, nil
}

func canRankSimpleJoinAggregate(env ExecEnv, join *simpleJoinPlan) (bool, error) {
	// Tie order and floating-point accumulation depend on probe order. The
	// generic inner hash join probes the left input only when it is larger.
	if len(join.left.Rows) <= hashJoinThreshold || len(join.left.Rows) <= len(join.right.Rows) {
		return false, nil
	}
	ok, err := nativeHashJoinKeys(env, join.left.Rows, join.leftKey)
	if !ok || err != nil {
		return ok, err
	}
	return nativeHashJoinKeys(env, join.right.Rows, join.rightKey)
}

func nativeHashJoinKeys(env ExecEnv, rows [][]any, col int) (bool, error) {
	// comparableKeyPart preserves these interface values, so both hash
	// tables match exactly the same keys even for mixed runtime types.
	for i, row := range rows {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return true, err
			}
		}
		switch row[col].(type) {
		case nil, int, int64, float64, bool, string:
		default:
			return false, nil
		}
	}
	return true, nil
}

// simpleJoinAggregateCountStarOnly identifies the particularly common
// `SELECT group_col, COUNT(*) ... GROUP BY group_col` shape. A regular
// simpleAggregateState is deliberately general (it can hold decimal SUM/AVG
// and MIN/MAX state). COUNT(*)
// needs only a group value and an integer, so keeping that state compact makes
// high-cardinality join/group queries substantially lighter on the allocator.
func simpleJoinAggregateCountStarOnly(plan *simpleJoinAggregatePlan) bool {
	if len(plan.projs) != 2 {
		return false
	}
	groupCols, countStars := 0, 0
	for _, proj := range plan.projs {
		switch proj.kind {
		case aggGroupCol:
			groupCols++
		case aggCount:
			if proj.arg != nil {
				return false
			}
			countStars++
		default:
			return false
		}
	}
	return groupCols == 1 && countStars == 1
}

type simpleJoinCountState struct {
	groupValue any
	count      int
}

func executeSimpleJoinCountStarFastPath(env ExecEnv, plan *simpleJoinAggregatePlan, rightByKey *simpleJoinRightIndex) (*ResultSet, bool, error) {
	var probePhase *queryPhase
	if env.profile != nil {
		_, probePhase = startQueryPhase(env, "JOIN PROBE/FILTER/AGGREGATE", "raw equi-join compact COUNT(*)")
		defer probePhase.finish(-1)
	}
	// Keep the compact states in one contiguous slice. The map only needs an
	// index, which avoids one heap object for every distinct group.
	groups := make(map[string]int)
	order := make([]simpleJoinCountState, 0)
	keyBuf := make([]byte, 0, 32)
	addCount := func(groupValue any, count int) {
		keyBuf = writeSingleGroupKey(keyBuf[:0], groupValue)
		stateIndex, exists := groups[string(keyBuf)]
		if !exists {
			stateIndex = len(order)
			groups[string(keyBuf)] = stateIndex
			order = append(order, simpleJoinCountState{groupValue: groupValue})
		}
		order[stateIndex].count += count
	}
	// A left group is constant across the bucket. Side filters have already
	// been applied, so a join with no residual needs only its match count.
	countWholeBucket := plan.groupSide == 0 && plan.join.where == nil
	for i, left := range plan.join.left.Rows {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		if plan.join.leftFilter != nil {
			match, err := plan.join.leftFilter(left)
			if err != nil {
				return nil, true, err
			}
			if !match {
				continue
			}
		}
		leftKey := left[plan.join.leftKey]
		if leftKey == nil {
			continue
		}
		rowID := rightByKey.first(comparableKeyPart(leftKey))
		if countWholeBucket {
			if rowID != 0 {
				count := 1
				for rowID = rightByKey.after(rowID); rowID != 0; rowID = rightByKey.after(rowID) {
					count++
				}
				addCount(left[plan.groupCol], count)
			}
			continue
		}
		for ; rowID != 0; rowID = rightByKey.after(rowID) {
			right := rightByKey.rows[rowID-1]
			match, err := evalJoinRawWhere(plan.join, left, right)
			if err != nil {
				return nil, true, err
			}
			if !match {
				continue
			}
			var groupValue any
			if plan.groupSide == 0 {
				groupValue = left[plan.groupCol]
			} else {
				groupValue = right[plan.groupCol]
			}
			addCount(groupValue, 1)
		}
	}

	probePhase.finish(int64(len(order)))
	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "materialize join aggregate results")
	}
	rows := make([]Row, 0, len(order))
	for _, state := range order {
		row := make(Row, len(plan.projs))
		for _, proj := range plan.projs {
			if proj.kind == aggGroupCol {
				row[strings.ToLower(proj.name)] = state.groupValue
			} else {
				row[strings.ToLower(proj.name)] = state.count
			}
		}
		rows = append(rows, row)
	}
	projectPhase.finish(int64(len(rows)))
	return &ResultSet{Cols: plan.outputCols, Rows: rows}, true, nil
}

// accumulateSimpleJoinAggregateState mirrors accumulateSimpleAggregateState
// (exec_fastpath_aggregate.go) exactly, but evaluates each aggregate's
// argument against a joined (left, right) row pair via evalJoinRawExpr
// instead of a single-table raw row via evalRawExpr. The two are kept as
// separate functions (rather than parameterizing one over an eval closure)
// so the already-optimized single-table accumulation loop is not made to pay
// for a per-row closure allocation it does not need.
func accumulateSimpleJoinAggregateState(join *simpleJoinPlan, left, right []any, state *simpleAggregateState, projs []simpleAggregateProjection) error {
	for i, proj := range projs {
		switch proj.kind {
		case aggGroupCol:
			continue
		case aggCount:
			if proj.arg == nil {
				state.counts[i]++
				continue
			}
			v, err := evalJoinRawExpr(join, left, right, proj.arg)
			if err != nil {
				return err
			}
			if v != nil {
				state.counts[i]++
			}
		case aggSum, aggAvg:
			v, err := evalJoinRawExpr(join, left, right, proj.arg)
			if err != nil {
				return err
			}
			if v == nil {
				continue
			}
			state.addSum(i, v, len(projs))
		case aggMin, aggMax:
			v, err := evalJoinRawExpr(join, left, right, proj.arg)
			if err != nil {
				return err
			}
			state.addMinMax(i, proj.kind, v)
		}
	}
	return nil
}

func buildSimpleJoinAggregatePlan(env ExecEnv, s *Select) (*simpleJoinAggregatePlan, bool, error) {
	if !simpleJoinAggregateEligibleSelect(s) {
		return nil, false, nil
	}
	ranked := len(s.OrderBy) > 0
	if ranked && (env.triggerRow != nil || isCatalogOrSysTableRef(s.From.Table) || isCatalogOrSysTableRef(s.Joins[0].Right.Table)) {
		return nil, false, nil
	}
	if isCatalogViewSource(env, s.From.Table) || isCatalogViewSource(env, s.Joins[0].Right.Table) {
		return nil, false, nil
	}
	if anyWindowInSelect(s.Projs) || !isSimpleRawPredicate(s.Where) {
		return nil, false, nil
	}
	groupRef, ok := s.GroupBy[0].(*VarRef)
	if !ok {
		return nil, false, nil
	}

	left, right, err := loadSimpleJoinTables(env, s)
	if err != nil {
		if ranked {
			return nil, false, nil
		}
		return nil, true, err
	}
	cache := s.simpleJoinAggregatePlanCache
	// A bound parameter can be stored in an expression node while the parsed
	// statement is reused. Cache only parameter-independent plans, exactly as
	// the plain join fast path does.
	cacheable := cache != nil && !exprContainsBoundParameter(s.Where)
	if cacheable {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if cache.plan != nil && cache.left == left && cache.right == right &&
			cache.plan.leftStructVersion == left.StructVersion() &&
			cache.plan.rightStructVersion == right.StructVersion() {
			return cache.plan, true, nil
		}
	}

	leftAlias, rightAlias := aliasOr(s.From), aliasOr(s.Joins[0].Right)
	var leftIndex, rightIndex map[string]int
	if ranked {
		if strings.ToLower(leftAlias) == strings.ToLower(rightAlias) {
			return nil, false, nil
		}
		leftIndex = rankedJoinColumnIndex(left, leftAlias)
		rightIndex = rankedJoinColumnIndex(right, rightAlias)
		if leftIndex == nil || rightIndex == nil {
			return nil, false, nil
		}
	} else {
		leftIndex = simpleColumnIndex(left, leftAlias)
		rightIndex = simpleColumnIndex(right, rightAlias)
	}
	leftKey, rightKey, ok := simpleJoinKeys(s.Joins[0].On, leftIndex, rightIndex)
	if !ok {
		return nil, false, nil
	}
	if !simpleJoinExprResolvable(s.Where, leftIndex, rightIndex) {
		return nil, false, nil
	}

	groupSide, groupCol := resolveSimpleJoinProjectionRef(groupRef, leftIndex, rightIndex)
	if groupCol < 0 {
		return nil, false, nil
	}

	projs, outputCols, hasAgg, eligible := buildSimpleJoinAggregateProjections(s.Projs, leftIndex, rightIndex, groupSide, groupCol)
	if !eligible || !hasAgg {
		return nil, false, nil
	}
	if ranked && !rankedJoinAggregateProjections(s.OrderBy, projs) {
		return nil, false, nil
	}

	joinPlan := &simpleJoinPlan{
		left:       left,
		right:      right,
		leftIndex:  leftIndex,
		rightIndex: rightIndex,
		leftKey:    leftKey,
		rightKey:   rightKey,
		where:      s.Where,
	}
	joinPlan.leftFilter, joinPlan.rightFilter, joinPlan.where = buildSimpleJoinFilters(s.Where, leftIndex, rightIndex)

	plan := &simpleJoinAggregatePlan{
		join:               joinPlan,
		leftStructVersion:  left.StructVersion(),
		rightStructVersion: right.StructVersion(),
		groupSide:          groupSide,
		groupCol:           groupCol,
		projs:              projs,
		outputCols:         outputCols,
	}
	if cacheable {
		cache.left = left
		cache.right = right
		cache.plan = plan
	}
	return plan, true, nil
}

// Use the alias-qualified names present in the materialized join. A column
// name containing a dot could overwrite a qualified key when rows merge.
func rankedJoinColumnIndex(table *storage.Table, alias string) map[string]int {
	index := make(map[string]int, len(table.Cols))
	prefix := strings.ToLower(alias) + "."
	for i, col := range table.Cols {
		if strings.Contains(col.Name, ".") {
			return nil
		}
		name := prefix + strings.ToLower(col.Name)
		if _, exists := index[name]; exists {
			return nil
		}
		index[name] = i
	}
	return index
}

func rankedJoinAggregateProjections(order []OrderItem, projs []simpleAggregateProjection) bool {
	if !uniqueAggregateNames(projs) {
		return false
	}
	// Match the materialized aggregate path's direct argument and sort
	// lookups, including aliases on computed aggregate values.
	for _, proj := range projs {
		switch arg := proj.arg.(type) {
		case nil, *VarRef:
		case *Literal:
			if arg.Parameter {
				return false
			}
		default:
			return false
		}
	}
	plan := simpleAggregatePlan{projs: projs}
	for _, item := range order {
		if aggregateOrderProjection(&plan, item) < 0 {
			return false
		}
	}
	return true
}

func simpleJoinAggregateEligibleSelect(s *Select) bool {
	unpaged := len(s.OrderBy) == 0 && s.Limit == nil && s.Offset == nil
	ranked := len(s.OrderBy) > 0 && s.Limit != nil && *s.Limit > 0 && s.Where == nil
	return !s.Distinct && len(s.DistinctOn) <= 0 && len(s.CTEs) <= 0 &&
		s.Having == nil && s.Union == nil && (unpaged || ranked) &&
		s.From.Table != "" && s.From.Subquery == nil && s.From.TableFunc == nil && len(s.Joins) == 1 &&
		s.Joins[0].Type == JoinInner && s.Joins[0].Right.Table != "" && s.Pivot == nil &&
		s.Joins[0].Right.Subquery == nil && s.Joins[0].Right.TableFunc == nil &&
		!isSQLiteSchemaTable(s.From.Table) && !isSQLiteSchemaTable(s.Joins[0].Right.Table) &&
		len(s.GroupBy) == 1
}

// buildSimpleJoinAggregateProjections accepts only a bare reference to the
// (single) GROUP BY column, or a supported aggregate function over a
// join-resolvable argument -- the same restriction buildSimpleAggregateProjection
// applies for the no-join case. Anything else (a differently-named bare
// column, a non-aggregate expression, COUNT(DISTINCT ...), a window
// function, ...) reports ineligible so the caller falls through to the
// generic path unchanged.
func buildSimpleJoinAggregateProjections(items []SelectItem, leftIndex, rightIndex map[string]int, groupSide, groupCol int) ([]simpleAggregateProjection, []string, bool, bool) {
	projs := make([]simpleAggregateProjection, 0, len(items))
	outputCols := make([]string, 0, len(items))
	hasAgg := false

	for i, it := range items {
		if it.Star {
			return nil, nil, false, false
		}
		name := projName(it, i)

		if ref, ok := it.Expr.(*VarRef); ok {
			side, colIdx := resolveSimpleJoinProjectionRef(ref, leftIndex, rightIndex)
			if colIdx < 0 || side != groupSide || colIdx != groupCol {
				return nil, nil, false, false
			}
			projs = append(projs, simpleAggregateProjection{name: name, kind: aggGroupCol, groupIndex: 0})
			outputCols = append(outputCols, name)
			continue
		}

		fc, ok := it.Expr.(*FuncCall)
		if !ok || fc.Distinct || fc.Over != nil || fc.Filter != nil {
			return nil, nil, false, false
		}
		var kind aggKind
		switch fc.Name {
		case "COUNT":
			kind = aggCount
			if fc.Star {
				if len(fc.Args) != 0 {
					return nil, nil, false, false
				}
			} else if len(fc.Args) != 1 {
				return nil, nil, false, false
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
			return nil, nil, false, false
		}
		if kind != aggCount && (fc.Star || len(fc.Args) != 1) {
			return nil, nil, false, false
		}

		var arg Expr
		if !fc.Star {
			arg = fc.Args[0]
			if !isSimpleRawExpr(arg) || !simpleJoinExprResolvable(arg, leftIndex, rightIndex) {
				return nil, nil, false, false
			}
		}
		projs = append(projs, simpleAggregateProjection{name: name, kind: kind, arg: arg})
		outputCols = append(outputCols, name)
		hasAgg = true
	}
	return projs, outputCols, hasAgg, true
}
