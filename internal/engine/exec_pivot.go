package engine

import (
	"fmt"
	"strings"
)

// Each occurrence in the IN list is a separate output, even when two
// aliases select the same value.
type pivotOutputs struct {
	names    []string
	keys     []any
	text     map[string][]int
	integers map[int64][]int
	scratch  []int
}

func bindPivotOutputs(env ExecEnv, pv *PivotClause) (*pivotOutputs, error) {
	out := &pivotOutputs{names: make([]string, len(pv.Values)), keys: make([]any, len(pv.Values))}
	text, integers := true, true
	for i, v := range pv.Values {
		key, err := evalExpr(env, v.Expr, Row{})
		if err != nil {
			return nil, fmt.Errorf("PIVOT: evaluating IN-list value: %w", err)
		}
		name := v.Alias
		if name == "" {
			name = fmt.Sprint(key)
		}
		out.names[i] = strings.ToLower(name)
		out.keys[i] = key
		_, str := key.(string)
		_, num := integerOperand(key)
		text = text && str
		integers = integers && num
	}
	if text {
		out.text = make(map[string][]int, len(out.keys))
		for i, key := range out.keys {
			k := key.(string)
			out.text[k] = append(out.text[k], i)
		}
	} else if integers {
		out.integers = make(map[int64][]int, len(out.keys))
		for i, key := range out.keys {
			k, _ := integerOperand(key)
			out.integers[k] = append(out.integers[k], i)
		}
	}
	return out, nil
}

// Mixed numeric comparisons, including decimals, must use compare with
// the source cell on the left. The result is valid until the next call.
func (out *pivotOutputs) matches(value any) []int {
	if value == nil {
		return nil
	}
	if out.text != nil {
		if s, ok := value.(string); ok {
			return out.text[s]
		}
	}
	if out.integers != nil {
		if n, ok := integerOperand(value); ok {
			return out.integers[n]
		}
	}
	out.scratch = out.scratch[:0]
	for i, key := range out.keys {
		if cmp, err := compare(value, key); err == nil && cmp == 0 {
			out.scratch = append(out.scratch, i)
		}
	}
	return out.scratch
}

// executeTablePivot aggregates direct columns before materializing any
// source row maps. The caller still projects, orders and pages the result.
func executeTablePivot(env ExecEnv, s *Select) ([]Row, bool, error) {
	pv := s.Pivot
	ref, direct := pv.ValueExpr.(*VarRef)
	if !direct || strings.Contains(ref.Name, ".") || len(s.Joins) != 0 ||
		s.From.Table == "" || s.From.Subquery != nil || s.From.TableFunc != nil ||
		isCatalogOrSysTableRef(s.From.Table) || isSQLiteSchemaTable(s.From.Table) {
		return nil, false, nil
	}
	kind, ok := simpleAggFuncKinds[pv.AggFunc]
	if pv.AggFunc == "COUNT" {
		kind = aggCount
	} else if !ok {
		return nil, false, nil
	}
	table, err := env.db.Get(env.tenant, s.From.Table)
	if err != nil {
		return nil, false, nil // views use normal source resolution
	}
	pivotName, valueName := strings.ToLower(pv.PivotCol), strings.ToLower(ref.Name)
	pivot, value := -1, -1
	var groupCols []int
	var names []string
	positions := make(map[string]int, len(table.Cols))
	for i, col := range table.Cols {
		name := strings.ToLower(col.Name)
		if _, exists := positions[name]; exists || strings.Contains(name, ".") {
			return nil, false, nil
		}
		positions[name] = i
		if name == pivotName {
			pivot = i
		}
		if name == valueName {
			value = i
		}
		if name != pivotName && name != valueName {
			groupCols = append(groupCols, i)
			names = append(names, name)
		}
	}
	if pivot < 0 || value < 0 {
		return nil, false, nil
	}
	var filter func([]any) (bool, error)
	if s.Where != nil {
		filter = reshapeFilter(positions, s.Where)
		if filter == nil {
			return nil, false, nil
		}
	}
	_, phase := startQueryPhase(env, "PIVOT", "aggregate stored rows")
	defer phase.finish(-1)
	outputs, err := bindPivotOutputs(env, pv)
	if err != nil {
		return nil, true, err
	}
	projs := make([]simpleAggregateProjection, len(outputs.names))
	for i := range projs {
		projs[i].kind = kind
	}
	groups := newAggregateGroups(projs, len(groupCols))
	for i, row := range table.Rows {
		if i&255 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		if filter != nil {
			match, err := filter(row)
			if err != nil {
				return nil, true, err
			}
			if !match {
				continue
			}
		}
		// Even a group with no matching category must appear in the result.
		state := groups.state(row, groupCols)
		v := row[value]
		if v == nil {
			continue
		}
		for _, pos := range outputs.matches(row[pivot]) {
			switch kind {
			case aggCount:
				*state.countAt(pos)++
			case aggSum, aggAvg:
				state.addSum(pos, v, len(projs))
			case aggMin, aggMax:
				state.addMinMax(pos, kind, v)
			}
		}
	}
	rows := make([]Row, 0, len(groups.order))
	for i, state := range groups.order {
		if i&255 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		row := make(Row, len(names)+len(projs))
		for i, name := range names {
			row[name] = state.groupValues()[i]
		}
		for i, name := range outputs.names {
			row[name] = simpleAggregateProjectionValue(state, projs[i], i)
		}
		rows = append(rows, row)
	}
	phase.finish(int64(len(rows)))
	return rows, true, nil
}

// Use the same three-valued comparison as the row-map WHERE evaluator.
// Whole expressions that need a row context stay on the general path.
func reshapeFilter(positions map[string]int, where Expr) func([]any) (bool, error) {
	switch ex := where.(type) {
	case *Binary:
		ref, column := ex.Left.(*VarRef)
		lit, literal := ex.Right.(*Literal)
		if column && literal && isComparisonOp(ex.Op) {
			if pos, ok := positions[strings.ToLower(ref.Name)]; ok {
				return func(row []any) (bool, error) {
					result, err := triCompareVals(row[pos], lit.Val, ex.Op)
					return result == tvTrue, err
				}
			}
		}
	case *IsNull:
		if ref, ok := ex.Expr.(*VarRef); ok {
			if pos, ok := positions[strings.ToLower(ref.Name)]; ok {
				return func(row []any) (bool, error) {
					return isNull(row[pos]) != ex.Negate, nil
				}
			}
		}
	}
	// Compound predicates use the normal WHERE evaluator, including its
	// short-circuit and UNKNOWN rules. Populate only referenced fields in
	// one execution-local row, never a map per candidate.
	type field struct {
		name string
		pos  int
	}
	var fields []field
	scratch := make(Row)
	_, valid := resolveRowReferences(where, func(name string) (string, bool) {
		pos, ok := positions[name]
		if _, seen := scratch[name]; ok && !seen {
			fields = append(fields, field{name, pos})
			scratch[name] = nil
		}
		return name, ok
	})
	if !valid {
		return nil
	}
	filter := buildRowWhereFilter(where)
	if filter == nil {
		return nil
	}
	return func(row []any) (bool, error) {
		for _, f := range fields {
			scratch[f.name] = row[f.pos]
		}
		result, err := filter(scratch)
		return result == tvTrue, err
	}
}
