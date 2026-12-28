package engine

import (
	"context"
	"fmt"
	"math"
)

// Batches reference the original rows. Filtering precedes column extraction,
// and scratch memory is bounded by the batch size and referenced columns.
const aggregateBatchSize = 256
const aggregateBatchMinRows = 2048

type aggregateBatchInput struct {
	column   int
	fallback *Literal // COALESCE(column, literal), otherwise nil
}

func (input aggregateBatchInput) value(row []any) any {
	v := row[input.column]
	if v == nil && input.fallback != nil {
		return input.fallback.Val
	}
	return v
}

type aggregateBatchColumn struct {
	aggregateBatchInput
	numberSlot int // numeric scratch index + 1, or zero when no SUM or AVG reads this input
	// Ungrouped inputs without SUM or AVG store their non-NULL count in
	// the first word. Other inputs store a per-row validity bitmap.
	valid [aggregateBatchSize / 64]uint64
}

type aggregateBatchNumbers struct {
	// Each cell needs one word. isInt selects between int64 and the exact
	// bit representation of a float64 for non-NULL input.
	values [aggregateBatchSize]uint64
	isInt  [aggregateBatchSize / 64]uint64
	// These describe the current batch's non-NULL cells, so homogeneous
	// batches can accumulate without testing each cell's numeric type.
	hasInt, hasFloat bool
}

type aggregateBatchOp struct {
	kind       aggKind
	projection int
	column     int // -1 counts every selected row
	copyFrom   int // canonical projection + 1; zero means accumulate this op
}

// MIN/MAX read the original cells so ties retain the first value's type.
// SUM/AVG switch to scalar accumulation for decimals and nonnumeric inputs
// without evaluating the batch predicate again.
func aggregateBatchEligible(plan *simpleAggregatePlan, source *simpleSelectPlan) bool {
	if len(plan.groupExprs) != 0 {
		return false
	}
	n := len(simplePlanRows(source))
	if source.rowIDs != nil {
		n = len(source.rowIDs)
	}
	if n < aggregateBatchMinRows {
		return false
	}
	// Validate the whole shape before allocating any batch scratch.
	hasAggregate := false
	for _, proj := range plan.projs {
		// Per-aggregate predicates use scalar raw accumulation; sharing a
		// batch's sample counts would otherwise mix different filtered sets.
		if proj.filter != nil {
			return false
		}
		switch proj.kind {
		case aggGroupCol:
			continue
		case aggCount:
			if proj.arg != nil && proj.argColumn == 0 {
				// A non-NULL literal counts the same selected rows as COUNT(*).
				if arg, ok := proj.arg.(*Literal); !ok || isNull(arg.Val) {
					return false
				}
			}
			hasAggregate = true
		case aggSum, aggAvg:
			if proj.argColumn == 0 {
				if _, fallback := rawCoalesceColumn(plan.colIndex, proj.arg); fallback == nil {
					return false
				}
			}
			hasAggregate = true
		case aggMin, aggMax:
			if proj.argColumn == 0 {
				return false
			}
			hasAggregate = true
		default:
			return false
		}
	}
	return hasAggregate
}

func buildAggregateBatch(plan *simpleAggregatePlan, source *simpleSelectPlan) ([]aggregateBatchColumn, []aggregateBatchOp, bool) {
	if !aggregateBatchEligible(plan, source) {
		return nil, nil, false
	}
	// Resolve/deduplicate column numbers first so append never copies populated
	// vectors. SUM(x), AVG(x), COUNT(x) share one extraction and validity bitmap.
	inputs := make([]aggregateBatchInput, 0, len(plan.projs))
	ops := make([]aggregateBatchOp, 0, len(plan.projs))
	for i, proj := range plan.projs {
		if proj.kind == aggGroupCol {
			continue
		}
		col := -1
		input := aggregateBatchInput{column: proj.argColumn - 1}
		if proj.argColumn == 0 && (proj.kind == aggSum || proj.kind == aggAvg) {
			input.column, input.fallback = rawCoalesceColumn(plan.colIndex, proj.arg)
		}
		if input.column >= 0 {
			for j, id := range inputs {
				if id == input {
					col = j
					break
				}
			}
			if col < 0 {
				col = len(inputs)
				inputs = append(inputs, input)
			}
		}
		ops = append(ops, aggregateBatchOp{kind: proj.kind, projection: i, column: col})
	}
	cols := make([]aggregateBatchColumn, len(inputs))
	for i, input := range inputs {
		cols[i].aggregateBatchInput = input
	}
	numberSlots := 0
	for _, op := range ops {
		if op.kind == aggSum || op.kind == aggAvg {
			col := &cols[op.column]
			if col.numberSlot == 0 {
				numberSlots++
				col.numberSlot = numberSlots
			}
		}
	}
	// Numeric SUM/AVG/COUNT of the same column have identical sample counts,
	// and SUM/AVG have identical running sums. Accumulate one representative
	// while batches remain numeric. COUNT(*) duplicates can share too.
	for i, op := range ops {
		if op.kind == aggMin || op.kind == aggMax {
			continue
		}
		for _, candidate := range ops {
			if candidate.column != op.column || candidate.kind == aggMin || candidate.kind == aggMax {
				continue
			}
			if op.column >= 0 && cols[op.column].numberSlot != 0 && candidate.kind == aggCount {
				continue // a count cannot supply the sum needed by SUM/AVG
			}
			if candidate.projection != op.projection {
				ops[i].copyFrom = candidate.projection + 1
			}
			break
		}
	}
	return cols, ops, true
}

func selectAggregateBatch(ctx context.Context, source *simpleSelectPlan, rows, selected [][]any, start, end int, needsFilter bool) (int, error) {
	count := 0
	for i := start; i < end; i++ {
		if i&63 == 0 {
			if err := checkCtx(ctx); err != nil {
				return 0, err
			}
		}
		id := i
		if source.rowIDs != nil {
			id = source.rowIDs[i]
		}
		if id < 0 || id >= len(rows) {
			return 0, fmt.Errorf("index %q returned invalid row id %d", source.indexName, id)
		}
		row := rows[id]
		match := true
		if needsFilter {
			var err error
			if source.filter != nil {
				match, err = source.filter(row)
			} else {
				match, err = evalRawWhere(source, row)
			}
			if err != nil {
				return 0, err
			}
		}
		if match {
			selected[count] = row
			count++
		}
	}
	return count, nil
}

// Once a single SUM or AVG has promoted to REAL, accumulate in input
// order without materializing another numeric vector. The first batches
// still use sumAccumulator for exact integers and overflow promotion.
// A decimal or short row leaves the entire batch for scalar evaluation.
func accumulateRealBatch(state *simpleAggregateState, projection int, input aggregateBatchInput, rows [][]any) bool {
	slot := state.sumAt(projection)
	sum := math.Float64frombits(slot.bits)
	count := 0
	for _, row := range rows {
		if input.column >= len(row) {
			return false
		}
		v := input.value(row)
		if v == nil {
			continue
		}
		x, ok := numeric(v)
		if !ok {
			return false
		}
		sum += x
		count++
	}
	slot.bits = math.Float64bits(sum)
	*state.countAt(projection) += count
	return true
}

func executeAggregateBatches(env ExecEnv, plan *simpleAggregatePlan, source *simpleSelectPlan, cols []aggregateBatchColumn, ops []aggregateBatchOp) (*ResultSet, bool, error) {
	numberSlots := 0
	for _, col := range cols {
		numberSlots = max(numberSlots, col.numberSlot)
	}
	// COUNT needs just the validity bitmap. A single SUM or AVG column
	// fits in local scratch, and wider aggregations allocate only what they use.
	var scratch [1]aggregateBatchNumbers
	var numbers []aggregateBatchNumbers
	if numberSlots <= len(scratch) {
		numbers = scratch[:numberSlots]
	} else {
		numbers = make([]aggregateBatchNumbers, numberSlots)
	}
	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/AGGREGATE", "batched accumulation; scalar fallback for nonnumeric values")
		defer scanPhase.finish(-1)
	}
	rows := simplePlanRows(source)
	n := len(rows)
	if source.rowIDs != nil {
		n = len(source.rowIDs)
	}
	var selected [aggregateBatchSize][]any
	var states [aggregateBatchSize]*simpleAggregateState
	groups := newAggregateGroups(plan.projs, len(plan.groupCols))
	key := make([]byte, 0, 64)
	var whole *simpleAggregateState
	var dense []*simpleAggregateState
	var grid denseGroupGrid
	var firstKey int
	if len(plan.groupCols) == 0 {
		whole = groups.state(nil, nil)
	} else if len(plan.groupCols) == 1 && source.rowIDs == nil && source.where == nil {
		var err error
		firstKey, dense, err = groups.denseIntegerSlots(env.ctx, rows, plan.groupCols[0])
		if err != nil {
			return nil, true, err
		}
	} else if len(plan.groupCols) == 2 && source.rowIDs == nil && source.where == nil {
		var err error
		grid, err = integerGroupGrid(env.ctx, rows, plan.groupCols[0], plan.groupCols[1])
		if err != nil {
			return nil, true, err
		}
	}
	// Once a runtime value needs scalar handling, retain that path for the
	// rest of the query: a state may now contain an exact rational accumulator.
	scalar := false
	singleSum := whole != nil && len(ops) == 1 && numberSlots == 1
	needsFilter := source.where != nil && !source.filterFullyCovered
	for start := 0; start < n; start += aggregateBatchSize {
		end := min(start+aggregateBatchSize, n)
		var batch [][]any
		if source.rowIDs == nil && !needsFilter {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
			batch = rows[start:end]
		} else {
			count, err := selectAggregateBatch(env.ctx, source, rows, selected[:], start, end, needsFilter)
			if err != nil {
				return nil, true, err
			}
			batch = selected[:count]
		}
		count := len(batch)
		if count == 0 {
			continue
		}
		if !scalar {
			if singleSum && whole.sumAt(ops[0].projection).isFloat {
				if accumulateRealBatch(whole, ops[0].projection, cols[0].aggregateBatchInput, batch) {
					continue
				}
				scalar = true
			} else {
				scalar = !extractAggregateColumns(batch, cols, numbers, whole == nil)
			}
			if scalar {
				// Materialize shared states before the first scalar row. COUNT(x)
				// and SUM(x) can diverge on nonnumeric values, and decimal promotion
				// must see each aggregate's complete preceding numeric history.
				copyAggregateBatchStates(groups.order, ops)
			}
		}
		if whole == nil {
			if dense != nil {
				col := plan.groupCols[0]
				for i, raw := range batch {
					slot := raw[col].(int) - firstKey
					state := dense[slot]
					if state == nil {
						state = groups.newState(raw, plan.groupCols)
						dense[slot] = state
					}
					states[i] = state
				}
			} else if grid.slots != nil {
				x, y := plan.groupCols[0], plan.groupCols[1]
				for i, raw := range batch {
					slot := (raw[x].(int)-grid.x0)*grid.stride + (raw[y].(int) - grid.y0)
					state := grid.slots[slot]
					if state == nil {
						state = groups.newState(raw, plan.groupCols)
						grid.slots[slot] = state
					}
					states[i] = state
				}
			} else if len(plan.groupCols) == 1 {
				for i, raw := range batch {
					states[i] = groups.state(raw, plan.groupCols)
				}
			} else {
				// Keep the composite-key buffer local to the batch loop; storing
				// it through the group store on every row adds write barriers.
				for i, raw := range batch {
					if len(plan.groupCols) == 2 {
						if state := groups.pairState(raw, plan.groupCols); state != nil {
							states[i] = state
							continue
						}
					}
					key = key[:0]
					for j, col := range plan.groupCols {
						if j != 0 {
							key = append(key, '\x1f')
						}
						key = writeFmtKeyPart(key, raw[col])
					}
					state := groups.other[string(key)]
					if state == nil {
						state = groups.newEncodedState(key, raw, plan.groupCols)
					}
					states[i] = state
				}
			}
		}
		if scalar {
			for i, raw := range batch {
				state := whole
				if state == nil {
					state = states[i]
				}
				if err := accumulateSimpleAggregateState(env, source, raw, state, plan.projs); err != nil {
					return nil, true, err
				}
			}
			continue
		}
		for _, op := range ops {
			if op.copyFrom != 0 {
				continue
			}
			if op.kind == aggMin || op.kind == aggMax {
				column := cols[op.column].column
				if whole != nil {
					best := whole.minMaxAt(op.projection)
					for _, row := range batch {
						updateMinMax(best, op.kind, row[column])
					}
				} else {
					for i, row := range batch {
						states[i].addMinMax(op.projection, op.kind, row[column])
					}
				}
			} else if whole != nil {
				accumulateWholeBatch(whole, count, cols, numbers, op)
			} else {
				accumulateGroupedBatch(states[:count], cols, numbers, op)
			}
		}
	}
	if !scalar {
		copyAggregateBatchStates(groups.order, ops)
	}
	scanPhase.finish(int64(len(groups.order)))
	rs, err := finalizeSimpleAggregateResultSet(env, plan, groups.order)
	return rs, true, err
}

func copyAggregateBatchStates(states []*simpleAggregateState, ops []aggregateBatchOp) {
	for _, op := range ops {
		if op.copyFrom == 0 {
			continue
		}
		for _, state := range states {
			*state.countAt(op.projection) = *state.countAt(op.copyFrom - 1)
			if op.kind != aggCount {
				*state.sumAt(op.projection) = *state.sumAt(op.copyFrom - 1)
			}
		}
	}
}

func extractAggregateColumns(rows [][]any, cols []aggregateBatchColumn, numbers []aggregateBatchNumbers, grouped bool) bool {
	for c := range cols {
		col := &cols[c]
		if !grouped && col.numberSlot == 0 {
			// A whole-table COUNT needs the batch's total. MIN/MAX read
			// the original values and benefit from the same shape check.
			count := 0
			for _, row := range rows {
				if col.column >= len(row) {
					return false
				}
				if row[col.column] != nil {
					count++
				}
			}
			col.valid[0] = uint64(count)
			continue
		}
		clear(col.valid[:])
		var typed *aggregateBatchNumbers
		if col.numberSlot != 0 {
			typed = &numbers[col.numberSlot-1]
			clear(typed.isInt[:])
			typed.hasInt, typed.hasFloat = false, false
		}
		for i, row := range rows {
			if col.column >= len(row) {
				return false // scalar evaluation reports the usual column error
			}
			v := col.value(row)
			if v == nil {
				continue
			}
			bit := uint64(1) << uint(i%64)
			col.valid[i/64] |= bit
			if typed == nil {
				continue
			}
			switch x := v.(type) {
			case int:
				typed.values[i] = uint64(x)
				typed.isInt[i/64] |= bit
				typed.hasInt = true
			case int64:
				typed.values[i] = uint64(x)
				typed.isInt[i/64] |= bit
				typed.hasInt = true
			case float64:
				typed.values[i] = math.Float64bits(x)
				typed.hasFloat = true
			default:
				return false
			}
		}
	}
	return true
}

func accumulateWholeBatch(state *simpleAggregateState, n int, cols []aggregateBatchColumn, numbers []aggregateBatchNumbers, op aggregateBatchOp) {
	p := op.projection
	countSlot := state.countAt(p)
	if op.column < 0 {
		*countSlot += n
		return
	}
	col := &cols[op.column]
	if op.kind == aggCount {
		// COUNT on a numeric input shares the SUM or AVG state.
		*countSlot += int(col.valid[0])
		return
	}
	typed := &numbers[col.numberSlot-1]
	count, acc := *countSlot, state.sumAt(p)
	switch {
	case !typed.hasInt && !typed.hasFloat:
		return // all cells are NULL
	case !typed.hasInt:
		// Keep the original addition order, including across batch boundaries.
		// Partial batch sums would change floating-point rounding.
		acc.addFloat(0) // switch to REAL; adding zero leaves the sum unchanged
		sum := math.Float64frombits(acc.bits)
		for i := 0; i < n; i++ {
			if col.valid[i/64]&(uint64(1)<<uint(i%64)) == 0 {
				continue
			}
			count++
			sum += math.Float64frombits(typed.values[i])
		}
		acc.bits = math.Float64bits(sum)
	default:
		for i := 0; i < n; i++ {
			bit := uint64(1) << uint(i%64)
			if col.valid[i/64]&bit == 0 {
				continue
			}
			count++
			if typed.isInt[i/64]&bit != 0 {
				acc.addInt(int64(typed.values[i]))
			} else {
				acc.addFloat(math.Float64frombits(typed.values[i]))
			}
		}
	}
	*countSlot = count
}

func accumulateGroupedBatch(states []*simpleAggregateState, cols []aggregateBatchColumn, numbers []aggregateBatchNumbers, op aggregateBatchOp) {
	p := op.projection
	if op.column < 0 {
		for _, state := range states {
			*state.countAt(p)++
		}
		return
	}
	col := &cols[op.column]
	var typed *aggregateBatchNumbers
	if op.kind != aggCount {
		typed = &numbers[col.numberSlot-1]
	}
	for i, state := range states {
		bit := uint64(1) << uint(i%64)
		if col.valid[i/64]&bit == 0 {
			continue
		}
		*state.countAt(p)++
		if typed == nil {
			continue
		}
		if typed.isInt[i/64]&bit != 0 {
			state.sumAt(p).addInt(int64(typed.values[i]))
		} else {
			state.sumAt(p).addFloat(math.Float64frombits(typed.values[i]))
		}
	}
}
