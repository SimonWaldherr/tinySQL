package engine

import (
	"context"
	"math"
	"sort"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type joinIntegerBounds struct {
	column           int
	minimum, maximum int64
}

// For pushed range predicates on one column, native integers can be
// compared directly in the probe. Other cell types retain the compiled filter.
// Read the bound at execution time so a prepared query can rebind it.
func bindJoinIntegerBounds(where Expr, leftIndex map[string]int) (joinIntegerBounds, bool) {
	predicate, ok := where.(*Binary)
	if !ok {
		return joinIntegerBounds{}, false
	}
	if predicate.Op == "AND" {
		left, ok := bindJoinIntegerBounds(predicate.Left, leftIndex)
		if !ok {
			return joinIntegerBounds{}, false
		}
		right, ok := bindJoinIntegerBounds(predicate.Right, leftIndex)
		if !ok || left.column != right.column {
			return joinIntegerBounds{}, false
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

func (bounds joinIntegerBounds) orderedPrimaryKeyRows(ctx context.Context, table *storage.Table) ([][]any, bool, error) {
	rows := table.Rows
	if len(rows) < 1024 || bounds.column >= len(table.Cols) {
		return nil, false, nil
	}
	column := table.Cols[bounds.column]
	if column.Type != storage.IntType || column.Constraint != storage.PrimaryKey {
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
	if err := checkCtx(ctx); err != nil {
		return nil, false, err
	}
	ordered, err := joinPrimaryKeyOrdered(ctx, table, bounds.column)
	if err != nil || !ordered {
		return nil, false, err
	}
	start, end := 0, len(rows)
	if bounds.minimum != math.MinInt64 {
		start = sort.Search(end, func(i int) bool {
			value, _ := integerOperand(rows[i][bounds.column])
			return value >= bounds.minimum
		})
	}
	if bounds.maximum != math.MaxInt64 {
		end = start + sort.Search(end-start, func(i int) bool {
			value, _ := integerOperand(rows[start+i][bounds.column])
			return value > bounds.maximum
		})
	}
	return rows[start:end], true, nil
}

type joinIntegerOrder struct {
	column, version, structVersion, rows int
	last                                 int64
	ordered                              bool
}

// The statement's content lock protects the rows. The derived-state lock
// protects the proof, and statement rollback drops it with other derived
// state. If only rows were appended, validate the suffix against the last key.
func joinPrimaryKeyOrdered(ctx context.Context, table *storage.Table, column int) (bool, error) {
	var previous joinIntegerOrder
	table.DerivedLock()
	if set := constraintIndexSetOf(table, false); set != nil && set.joinLeftOrder != nil {
		previous = *set.joinLeftOrder
	}
	table.DerivedUnlock()
	rows := table.Rows
	order := joinIntegerOrder{column: column, version: table.Version, structVersion: table.StructVersion(), rows: len(rows), last: math.MinInt64, ordered: true}
	start := 0
	if previous.rows > 0 && previous.column == column && previous.structVersion == order.structVersion {
		if previous.rows == len(rows) && previous.version == order.version {
			return previous.ordered, nil
		}
		if previous.rows < len(rows) {
			if !previous.ordered {
				return false, nil
			}
			start, order.last = previous.rows, previous.last
		}
	}
	for i := start; i < len(rows); i++ {
		if i&63 == 0 {
			if err := checkCtx(ctx); err != nil {
				return false, err
			}
		}
		row := rows[i]
		if column >= len(row) {
			order.ordered = false
			break
		}
		value, ok := integerOperand(row[column])
		if !ok || value < order.last {
			order.ordered = false
			break
		}
		order.last = value
	}
	table.DerivedLock()
	set := constraintIndexSetOf(table, true)
	if set.joinLeftOrder == nil {
		set.joinLeftOrder = new(joinIntegerOrder)
	}
	*set.joinLeftOrder = order
	table.DerivedUnlock()
	return order.ordered, nil
}
