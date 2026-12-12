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
	if !direct || strings.Contains(ref.Name, ".") || s.Where != nil || len(s.Joins) != 0 ||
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
	seen := make(map[string]bool)
	for i, col := range table.Cols {
		name := strings.ToLower(col.Name)
		if seen[name] || strings.Contains(name, ".") {
			return nil, false, nil
		}
		seen[name] = true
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
