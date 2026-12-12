package engine

import (
	"fmt"
	"strings"
)

func isRawCoalesce(call *FuncCall) bool {
	if call == nil || call.Over != nil || call.Filter != nil {
		return false
	}
	switch call.Name {
	case "COALESCE", "IFNULL", "NVL":
		return true
	}
	return false
}

// A column followed by a literal has no other expressions to evaluate.
// Retain the literal node so rebinding a parameter changes the fallback.
func rawCoalesceColumn(columns map[string]int, expr Expr) (int, *Literal) {
	call, ok := expr.(*FuncCall)
	if !ok || !isRawCoalesce(call) || len(call.Args) != 2 {
		return 0, nil
	}
	ref, ok := call.Args[0].(*VarRef)
	fallback, literal := call.Args[1].(*Literal)
	if !ok || !literal {
		return 0, nil
	}
	key := ref.Lower
	if key == "" {
		key = strings.ToLower(ref.Name)
	}
	column, found := columns[key]
	if !found || column < 0 {
		return 0, nil
	}
	return column, fallback
}

// Bind operands without evaluating them. NULL functions must still stop at
// the first non-NULL value, including zero, false and typed nil values.
func compileRawCoalesce(columns map[string]int, call *FuncCall) rawValueEvaluator {
	if !isRawCoalesce(call) {
		return nil
	}
	if column, fallback := rawCoalesceColumn(columns, call); fallback != nil {
		name := call.Args[0].(*VarRef).Name
		return func(raw []any) (any, error) {
			if column >= len(raw) {
				return nil, fmt.Errorf("column %q is out of range", name)
			}
			if v := raw[column]; v != nil {
				return v, nil
			}
			return fallback.Val, nil
		}
	}
	values := make([]rawValueEvaluator, len(call.Args))
	for i, arg := range call.Args {
		values[i] = compileRawValue(columns, arg)
		if values[i] == nil {
			return nil
		}
	}
	return func(raw []any) (any, error) {
		for _, value := range values {
			v, err := value(raw)
			if err != nil {
				return nil, err
			}
			if v != nil {
				return v, nil
			}
		}
		return nil, nil
	}
}
