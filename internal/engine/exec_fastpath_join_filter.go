package engine

import (
	"math"
	"strings"
)

type joinIntegerBounds struct {
	column           int
	minimum, maximum int64
}

// For one pushed column/literal range predicate, native integers can be
// compared directly in the probe. Other cell types retain the compiled filter.
// Read the bound at execution time so a prepared query can rebind it.
func bindJoinIntegerBounds(where Expr, leftIndex map[string]int) (joinIntegerBounds, bool) {
	predicate, ok := where.(*Binary)
	if !ok {
		return joinIntegerBounds{}, false
	}
	op := predicate.Op
	ref, refOK := predicate.Left.(*VarRef)
	literal, litOK := predicate.Right.(*Literal)
	if !refOK || !litOK {
		ref, refOK = predicate.Right.(*VarRef)
		literal, litOK = predicate.Left.(*Literal)
		if !refOK || !litOK {
			return joinIntegerBounds{}, false
		}
		op = reverseComparisonOp(op)
	}
	column, found := leftIndex[strings.ToLower(ref.Name)]
	value, isInteger := integerOperand(literal.Val)
	if !found || !isInteger {
		return joinIntegerBounds{}, false
	}
	bounds := joinIntegerBounds{column: column, minimum: math.MinInt64, maximum: math.MaxInt64}
	switch op {
	case "<":
		if value == math.MinInt64 {
			bounds.minimum = value + 1
			bounds.maximum = value
		} else {
			bounds.maximum = value - 1
		}
	case "<=":
		bounds.maximum = value
	case ">":
		if value == math.MaxInt64 {
			bounds.minimum = value
			bounds.maximum = value - 1
		} else {
			bounds.minimum = value + 1
		}
	case ">=":
		bounds.minimum = value
	default:
		return joinIntegerBounds{}, false
	}
	return bounds, true
}
