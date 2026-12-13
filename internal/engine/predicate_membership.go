package engine

import "errors"

// Literal lists can share the same typed lookup as IN subqueries. Unlike a
// statement-local subquery cache, a compiled filter can be used concurrently.
// Fill the rounded integer index before publishing the filter.
func literalInSet(ex *InExpr) *inSubquerySet {
	if ex.Subquery {
		return nil
	}
	for _, item := range ex.Values {
		lit, ok := item.(*Literal)
		if !ok || lit.Parameter {
			return nil
		}
	}
	set := &inSubquerySet{indexed: len(ex.Values) >= inSubqueryIndexMinRows}
	set.values = make([]any, 0, len(ex.Values))
	for _, item := range ex.Values {
		v := item.(*Literal).Val
		if v == nil {
			set.hasNull = true
			continue
		}
		set.values = append(set.values, v)
		if set.indexed {
			set.index(v)
		}
	}
	if len(set.integers) > 0 {
		set.integerReals = make(map[float64]struct{}, len(set.integers))
		for i := range set.integers {
			set.integerReals[float64(i)] = struct{}{}
		}
	}
	return set
}

func (s *inSubquerySet) testLiteral(value any, negate bool) (int, error) {
	if value == nil {
		return tvUnknown, nil
	}
	hit, err := s.contains(ExecEnv{}, value)
	if err != nil {
		return tvFalse, err
	}
	if !hit && s.hasNull {
		return tvUnknown, nil
	}
	return boolToTri(hit != negate), nil
}

// Keep arithmetic results unboxed when probing long literal lists. Raw SQL
// equality compares NaN differently from compare(), so use plain map probes.
func compileNumericInFilter(columns map[string]int, ex *InExpr) func([]any) (bool, error) {
	if len(ex.Values) < inSubqueryIndexMinRows {
		return nil
	}
	value := compileRawNumeric(columns, ex.Expr)
	if value == nil {
		return nil
	}
	set := literalInSet(ex)
	if set == nil {
		return nil
	}
	fallback := &simpleSelectPlan{colIndex: columns, rowTextCols: rawRowTextColumns(columns)}
	return func(row []any) (bool, error) {
		v, err := value(row)
		if errors.Is(err, errNumericFallback) {
			result, err := evalRawIn(fallback, row, ex)
			return toTri(result) == tvTrue, err
		}
		if err != nil || v.isNull {
			return false, err
		}
		var hit bool
		if v.isFloat {
			_, hit = set.reals[v.floatVal]
			if !hit {
				_, hit = set.integerReals[v.floatVal]
			}
		} else {
			_, hit = set.integers[v.intVal]
			if !hit {
				_, hit = set.reals[float64(v.intVal)]
			}
		}
		if hit {
			return !ex.Negate, nil
		}
		return ex.Negate && !set.hasNull, nil
	}
}
