// Accumulate groups over a two-table equi-join directly from stored rows.
// Ordered results require the same probe order and key equality as the
// materialized hash join.
package engine

import (
	"math"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type joinGroupColumn struct {
	side, column int
}

type simpleJoinAggregatePlan struct {
	join               *simpleJoinPlan
	compactCount       bool
	leftStructVersion  int
	rightStructVersion int
	groupBy            []joinGroupColumn
	projs              []simpleAggregateProjection
	outputCols         []string
}

func executeSimpleJoinAggregateFastPath(env ExecEnv, s *Select, columns *ColumnarResultSet) (*ResultSet, bool, error) {
	plan, ok, err := buildSimpleJoinAggregatePlan(env, s)
	if !ok || err != nil {
		return nil, ok, err
	}
	ranked := len(s.OrderBy) > 0
	if ranked {
		if len(plan.join.left.Rows) <= hashJoinThreshold {
			return nil, false, nil
		}
		if _, safe := plan.join.rankedFilters(s.Where); !safe {
			return nil, false, nil
		}
		ok, err := nativeSimpleJoinKeys(env, plan.join)
		if !ok || err != nil {
			return nil, ok, err
		}
	}

	var lookupPhase *queryPhase
	if env.profile != nil {
		_, lookupPhase = startQueryPhase(env, "JOIN LOOKUP", "build or reuse right index; distinct keys")
		defer lookupPhase.finish(-1)
	}
	probe, err := plan.join.probeRows(env.ctx, s.Where)
	if err != nil {
		return nil, true, err
	}
	rightByKey, err := plan.join.rightIndexForProbe(env.ctx, probe.rows, s.Where)
	if err != nil {
		return nil, true, err
	}
	lookupPhase.finish(int64(rightByKey.distinct))
	if plan.compactCount {
		return executeSimpleJoinCountStarFastPath(env, plan, probe, rightByKey)
	}

	var probePhase *queryPhase
	if env.profile != nil {
		_, probePhase = startQueryPhase(env, "JOIN PROBE/FILTER/AGGREGATE", "raw equi-join accumulation")
		defer probePhase.finish(-1)
	}
	groups := newAggregateGroups(plan.projs, len(plan.groupBy))
	groupCols := make([]int, len(plan.groupBy))
	var groupValues []any
	if len(plan.groupBy) == 1 {
		groupCols[0] = plan.groupBy[0].column
	} else {
		// Only the key crosses the join. New groups copy these values, so
		// every match can reuse the same scratch row.
		groupValues = make([]any, len(plan.groupBy))
		for i := range groupCols {
			groupCols[i] = i
		}
	}
	// Slots refer to one-based encounter positions in groups.order. A
	// dimension group without a match keeps the zero value and needs no state.
	var groupPositions [maxRightJoinTextRows]uint16
	for i, left := range probe.rows {
		// Check context cancellation every 64 rows to reduce channel-select overhead.
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		if probe.filter != nil {
			match, err := probe.matches(left)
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
		for rowID := rightByKey.lookup(comparableKeyPart(leftKeyVal)); rowID != 0; rowID = rightByKey.after(rowID) {
			right := rightByKey.rows[rowID-1]
			match, err := evalJoinRawWhere(plan.join, left, right)
			if err != nil {
				return nil, true, err
			}
			if !match {
				continue
			}

			var state *simpleAggregateState
			switch {
			case groupValues != nil:
				sides := [2][]any{left, right}
				for i, col := range plan.groupBy {
					groupValues[i] = sides[col.side][col.column]
				}
				state = groups.state(groupValues, groupCols)
			case rightByKey.groupSlots != nil:
				slot := rightByKey.groupSlots[rowID-1]
				if position := groupPositions[slot]; position != 0 {
					state = groups.order[position-1]
				} else {
					state = newSlottedJoinAggregateState(&groups, right, groupCols, len(rightByKey.groupSlots))
					groupPositions[slot] = uint16(len(groups.order))
				}
			case plan.groupBy[0].side == 1:
				state = groups.state(right, groupCols)
			default:
				state = groups.state(left, groupCols)
			}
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
			columns:    columns,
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

func newSlottedJoinAggregateState(groups *aggregateGroups, right []any, groupCols []int, rightRows int) *simpleAggregateState {
	// Use the dimension row count as an upper bound after several
	// distinct groups have matched. Sparse joins keep growing lazily.
	if len(groups.order) == 8 {
		capacity := min(rightRows, 64)
		groups.order = slices.Grow(groups.order, capacity-len(groups.order))
	}
	return groups.newState(right, groupCols)
}

const maxRightJoinTextRows = 1 << 8 // every group slot must fit in a byte

// rightJoinTextGroupSlots maps physical right rows to their group within a
// small dimension. Each execution accumulates only its own matching groups.
// Go map equality for string and nil agrees with aggregateGroups.state.
func rightJoinTextGroupSlots(rows [][]any, column int) []uint8 {
	if len(rows) == 0 || len(rows) > maxRightJoinTextRows {
		return nil
	}
	slots := make([]uint8, len(rows))
	byValue := make(map[any]uint8, len(rows))
	for row, raw := range rows {
		if column >= len(raw) {
			return nil
		}
		value := raw[column]
		switch value.(type) {
		case string, nil:
		default:
			return nil
		}
		slot, exists := byValue[value]
		if !exists {
			slot = uint8(len(byValue))
			byValue[value] = slot
		}
		slots[row] = slot
	}
	return slots
}

// A single group column and COUNT(*) need only the original key and an
// integer per group. Both projection orders can use the compact state.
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

func executeSimpleJoinCountStarFastPath(env ExecEnv, plan *simpleJoinAggregatePlan, probe joinProbe, rightByKey *simpleJoinRightIndex) (*ResultSet, bool, error) {
	var probePhase *queryPhase
	if env.profile != nil {
		_, probePhase = startQueryPhase(env, "JOIN PROBE/FILTER/AGGREGATE", "raw equi-join compact COUNT(*)")
		defer probePhase.finish(-1)
	}
	// Keep the compact states in one contiguous slice. The map only needs an
	// index, which avoids one heap object for every distinct group.
	groups := make(map[any]int)
	var encoded map[string]int
	var keyBuf []byte
	order := make([]simpleJoinCountState, 0)
	addCount := func(groupValue any, count int) {
		// Native equality matches GROUP BY except for signed zero and NaN.
		// Keep encoded values separate so a string cannot mimic a binary key.
		direct := false
		switch v := groupValue.(type) {
		case nil, int, int64, string, bool:
			direct = true
		case float64:
			direct = v != 0 && !math.IsNaN(v)
		}
		var position int
		if direct {
			position = groups[groupValue]
			if position == 0 {
				groups[groupValue] = len(order) + 1
			}
		} else {
			keyBuf = writeSingleGroupKey(keyBuf[:0], groupValue)
			position = encoded[string(keyBuf)]
			if position == 0 {
				if encoded == nil {
					encoded = make(map[string]int)
				}
				encoded[string(keyBuf)] = len(order) + 1
			}
		}
		if position == 0 {
			order = append(order, simpleJoinCountState{groupValue: groupValue, count: count})
		} else {
			order[position-1].count += count
		}
	}
	// A left group is constant across the bucket. Side filters have already
	// been applied, so a join with no residual needs only its match count.
	group := plan.groupBy[0]
	for i, left := range probe.rows {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		if probe.filter != nil {
			match, err := probe.matches(left)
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
		bucket := rightByKey.lookup(comparableKeyPart(leftKey))
		if plan.join.rightCountsOnly {
			if bucket != 0 {
				addCount(left[group.column], bucket)
			}
			continue
		}
		for rowID := bucket; rowID != 0; rowID = rightByKey.after(rowID) {
			right := rightByKey.rows[rowID-1]
			match, err := evalJoinRawWhere(plan.join, left, right)
			if err != nil {
				return nil, true, err
			}
			if !match {
				continue
			}
			var groupValue any
			if group.side == 0 {
				groupValue = left[group.column]
			} else {
				groupValue = right[group.column]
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

// accumulateSimpleJoinAggregateState reads direct arguments from the bound
// side of each joined row pair. Expressions use the joined-row evaluator.
func accumulateSimpleJoinAggregateState(join *simpleJoinPlan, left, right []any, state *simpleAggregateState, projs []simpleAggregateProjection) error {
	for i := range projs {
		proj := &projs[i]
		if proj.kind == aggGroupCol {
			continue
		}
		if proj.kind == aggCount && proj.arg == nil {
			*state.countAt(i)++
			continue
		}

		var v any
		switch {
		case proj.argColumn == 0:
			var err error
			v, err = evalJoinRawExpr(join, left, right, proj.arg)
			if err != nil {
				return err
			}
		case proj.argRight:
			v = right[proj.argColumn-1]
		default:
			v = left[proj.argColumn-1]
		}

		switch proj.kind {
		case aggCount:
			if v != nil {
				*state.countAt(i)++
			}
		case aggSum, aggAvg:
			if v != nil {
				state.addSum(i, v, len(projs))
			}
		case aggMin, aggMax:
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
	left, right, err := loadSimpleJoinTables(env, s)
	if err != nil {
		if ranked {
			return nil, false, nil
		}
		return nil, true, err
	}
	leftAlias, rightAlias := aliasOr(s.From), aliasOr(s.Joins[0].Right)
	// The generic hash join probes the larger input, choosing the SQL right
	// side on ties. Bind that input as our probe before checking the cache so
	// a change in relative table sizes also rebinds the plan.
	if ranked && len(left.Rows) <= len(right.Rows) {
		left, right = right, left
		leftAlias, rightAlias = rightAlias, leftAlias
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

	var leftIndex, rightIndex map[string]int
	if ranked {
		leftIndex, rightIndex = rankedJoinColumnIndexes(left, right, leftAlias, rightAlias)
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

	groupBy := make([]joinGroupColumn, len(s.GroupBy))
	for i, expr := range s.GroupBy {
		side, column := resolveSimpleJoinProjectionRef(expr, leftIndex, rightIndex)
		if column < 0 {
			return nil, false, nil
		}
		groupBy[i] = joinGroupColumn{side, column}
	}

	projs, outputCols, hasAgg, eligible := buildSimpleJoinAggregateProjections(s.Projs, leftIndex, rightIndex, groupBy)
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
	if ranked && len(groupBy) == 1 && groupBy[0].side == 1 && right.Cols[groupBy[0].column].Type == storage.TextType {
		joinPlan.rightTextGroupColumn = groupBy[0].column + 1
	}
	joinPlan.leftFilter, joinPlan.rightFilter, joinPlan.where = buildSimpleJoinFilters(s.Where, leftIndex, rightIndex)

	plan := &simpleJoinAggregatePlan{
		join:               joinPlan,
		leftStructVersion:  left.StructVersion(),
		rightStructVersion: right.StructVersion(),
		groupBy:            groupBy,
		projs:              projs,
		outputCols:         outputCols,
	}
	plan.compactCount = !ranked && simpleJoinAggregateCountStarOnly(plan)
	joinPlan.rightCountsOnly = plan.compactCount && groupBy[0].side == 0 && joinPlan.where == nil
	if cacheable {
		cache.left = left
		cache.right = right
		cache.plan = plan
	}
	return plan, true, nil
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
	unpaged := len(s.OrderBy) == 0 && s.Limit == nil && s.Offset == nil && len(s.GroupBy) == 1
	ranked := len(s.OrderBy) > 0 && (s.Limit == nil || *s.Limit > 0) && len(s.GroupBy) > 0
	return !s.Distinct && len(s.DistinctOn) <= 0 && len(s.CTEs) <= 0 &&
		s.Having == nil && s.Union == nil && (unpaged || ranked) &&
		s.From.Table != "" && s.From.Subquery == nil && s.From.TableFunc == nil && len(s.Joins) == 1 &&
		s.Joins[0].Type == JoinInner && s.Joins[0].Right.Table != "" && !s.reshapesRows() &&
		s.Joins[0].Right.Subquery == nil && s.Joins[0].Right.TableFunc == nil &&
		!isSQLiteSchemaTable(s.From.Table) && !isSQLiteSchemaTable(s.Joins[0].Right.Table)
}

// buildSimpleJoinAggregateProjections accepts only a bare reference to a
// GROUP BY column, or a supported aggregate function over a
// join-resolvable argument -- the same restriction buildSimpleAggregateProjection
// applies for the no-join case. Anything else (a differently-named bare
// column, a non-aggregate expression, COUNT(DISTINCT ...), a window
// function, ...) reports ineligible so the caller falls through to the
// generic path unchanged.
func buildSimpleJoinAggregateProjections(items []SelectItem, leftIndex, rightIndex map[string]int, groupBy []joinGroupColumn) ([]simpleAggregateProjection, []string, bool, bool) {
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
			groupIndex := slices.Index(groupBy, joinGroupColumn{side, colIdx})
			if groupIndex < 0 {
				return nil, nil, false, false
			}
			projs = append(projs, simpleAggregateProjection{name: name, kind: aggGroupCol, groupIndex: groupIndex})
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

		proj := simpleAggregateProjection{name: name, kind: kind}
		if !fc.Star {
			proj.arg = fc.Args[0]
			if ref, ok := proj.arg.(*VarRef); ok {
				key := ref.Lower
				if key == "" {
					key = strings.ToLower(ref.Name)
				}
				leftCol, onLeft := leftIndex[key]
				rightCol, onRight := rightIndex[key]
				if onLeft == onRight {
					return nil, nil, false, false
				}
				if onLeft {
					proj.argColumn = leftCol + 1
				} else {
					proj.argColumn = rightCol + 1
					proj.argRight = true
				}
			} else if !isSimpleRawExpr(proj.arg) || !simpleJoinExprResolvable(proj.arg, leftIndex, rightIndex) {
				return nil, nil, false, false
			}
		}
		projs = append(projs, proj)
		outputCols = append(outputCols, name)
		hasAgg = true
	}
	return projs, outputCols, hasAgg, true
}
