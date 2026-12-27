package engine

import (
	"context"
	"math"
	"sort"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type integerBounds struct {
	column           int
	minimum, maximum int64
}

// Bind the entire predicate, including both ends of a range, on each
// execution. Only native integer cells can bypass the original filter.
func bindIntegerBounds(where Expr, columns map[string]int) (integerBounds, bool) {
	if between, ok := where.(*BetweenExpr); ok {
		ref, isColumn := between.Expr.(*VarRef)
		lo, hasLo := between.Lo.(*Literal)
		hi, hasHi := between.Hi.(*Literal)
		if between.Negate || !isColumn || !hasLo || !hasHi {
			return integerBounds{}, false
		}
		column, found := columns[strings.ToLower(ref.Name)]
		minimum, loInt := integerOperand(lo.Val)
		maximum, hiInt := integerOperand(hi.Val)
		return integerBounds{column, minimum, maximum}, found && loInt && hiInt
	}
	predicate, ok := where.(*Binary)
	if !ok {
		return integerBounds{}, false
	}
	if predicate.Op == "AND" {
		left, ok := bindIntegerBounds(predicate.Left, columns)
		if !ok {
			return integerBounds{}, false
		}
		right, ok := bindIntegerBounds(predicate.Right, columns)
		if !ok || left.column != right.column {
			return integerBounds{}, false
		}
		left.minimum = max(left.minimum, right.minimum)
		left.maximum = min(left.maximum, right.maximum)
		return left, true
	}
	op := predicate.Op
	ref, refOK := predicate.Left.(*VarRef)
	literal, litOK := predicate.Right.(*Literal)
	if !refOK || !litOK {
		ref, refOK = predicate.Right.(*VarRef)
		literal, litOK = predicate.Left.(*Literal)
		if !refOK || !litOK {
			return integerBounds{}, false
		}
		op = reverseComparisonOp(op)
	}
	column, found := columns[strings.ToLower(ref.Name)]
	value, isInteger := integerOperand(literal.Val)
	if !found || !isInteger {
		return integerBounds{}, false
	}
	bounds := integerBounds{column: column, minimum: math.MinInt64, maximum: math.MaxInt64}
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
		return integerBounds{}, false
	}
	return bounds, true
}

func (bounds integerBounds) orderedPrimaryKeyRows(ctx context.Context, table *storage.Table) ([][]any, bool, error) {
	rows := table.Rows
	if len(rows) < minPhysicalOrderRows || bounds.column >= len(table.Cols) {
		return nil, false, nil
	}
	column := table.Cols[bounds.column]
	if (column.Type != storage.IntType && column.Type != storage.Int64Type) || column.Constraint != storage.PrimaryKey {
		return nil, false, nil
	}
	// Avoid validating order for a broad range. The midpoint only guides
	// that decision. Pruning always requires a proof over all physical rows.
	middle := rows[len(rows)/2]
	if bounds.column >= len(middle) {
		return nil, false, nil
	}
	value, integer := integerOperand(middle[bounds.column])
	if !integer || (value >= bounds.minimum && value <= bounds.maximum &&
		(bounds.minimum == math.MinInt64 || bounds.maximum == math.MaxInt64)) {
		return nil, false, nil
	}
	order, err := physicalIntegerOrder(ExecEnv{ctx: ctx}, table, bounds.column)
	if err != nil || order == integerOrderUnsorted {
		return nil, false, err
	}
	return bounds.slice(rows), true, nil
}

func firstIntegerAtLeast(rows [][]any, column int, minimum int64) int {
	return sort.Search(len(rows), func(i int) bool {
		value, _ := integerOperand(rows[i][column])
		return value >= minimum
	})
}

// slice requires a successful physicalIntegerOrder check on this column.
func (bounds integerBounds) slice(rows [][]any) [][]any {
	start, end := 0, len(rows)
	if bounds.minimum != math.MinInt64 {
		start = firstIntegerAtLeast(rows, bounds.column, bounds.minimum)
	}
	if bounds.maximum != math.MaxInt64 {
		end = start + sort.Search(end-start, func(i int) bool {
			value, _ := integerOperand(rows[start+i][bounds.column])
			return value > bounds.maximum
		})
	}
	return rows[start:end]
}
