package engine

import (
	"context"
	"math"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// An aggregate needs an exact window. Ordered pages can test additional
// predicates while visiting candidate rows, before consuming OFFSET.
type integerIndexWindow struct {
	storage.IntegerIndexRange
	column    int
	bounded   bool
	bounds    integerBounds
	hasBounds bool
	filter    func([]any) (bool, error)
}

type integerWindowMode uint8

const (
	windowPage integerWindowMode = iota
	windowAggregate
	windowNonNullAggregate
)

func findIntegerIndexWindow(table *storage.Table, columns map[string]int, where Expr, column int, mode integerWindowMode, trailing ...int) (integerIndexWindow, bool) {
	return integerIndexWindowFor(table, columns, where, column, mode, trailing, nil)
}

func integerIndexWindowFor(table *storage.Table, columns map[string]int, where Expr, column int, mode integerWindowMode, trailing []int, prefix []any) (integerIndexWindow, bool) {
	if len(table.Indexes) == 0 {
		return integerIndexWindow{}, false
	}
	var names [8]string
	for _, name := range appendIndexNames(names[:0], table) {
		idx := table.Indexes[name]
		if idx == nil || len(idx.Columns) <= len(trailing) {
			continue
		}
		first := len(idx.Columns) - len(trailing) - 1
		pos, err := table.ColIndex(idx.Columns[first])
		if err != nil || column >= 0 && column != pos ||
			(table.Cols[pos].Type != storage.IntType && table.Cols[pos].Type != storage.Int64Type) {
			continue
		}
		// An unrequested suffix would reorder ties that must retain table
		// order. Require every remaining component in the requested order.
		if !matchesIntegerSuffix(table, idx.Columns[first+1:], trailing) {
			continue
		}
		if first > cap(prefix) {
			prefix = make([]any, first)
		} else {
			prefix = prefix[:first]
			clear(prefix)
		}
		w := integerIndexWindow{
			IntegerIndexRange: storage.IntegerIndexRange{Index: idx, Prefix: prefix, Min: math.MinInt64, Max: math.MaxInt64},
			column:            pos,
		}
		var residual Expr
		if where != nil {
			residual = w.bind(where, columns, table)
		}
		if residual != nil && mode != windowPage {
			continue
		}
		if len(trailing) > 0 && residual != nil {
			// A sort-only index can be far more expensive than a point
			// lookup followed by a small sort. Leave such probes alone.
			if !w.bounded && first == 0 {
				continue
			}
			if len(table.Indexes) > 1 || w.Min == w.Max {
				if key, values, _ := selectSecondaryIndex(table, columns, where); key != nil && key.Unique && len(values) == len(key.Columns) {
					continue
				}
			}
		}
		if !w.complete(table, mode == windowNonNullAggregate, trailing) {
			continue
		}
		if residual != nil {
			if !safePagePredicate(columns, numericColumnProfileFor(table), where) {
				continue
			}
			// A second coordinate range can be tested directly after
			// safePagePredicate verified its physical integer type.
			w.bounds, w.hasBounds = bindIntegerBounds(residual, columns)
			if !w.hasBounds {
				w.filter = buildRawFilter(columns, residual)
				if w.filter == nil {
					continue
				}
			}
		}
		return w, true
	}
	return integerIndexWindow{}, false
}

func matchesIntegerSuffix(table *storage.Table, names []string, positions []int) bool {
	for i, name := range names {
		pos, err := table.ColIndex(name)
		if err != nil || pos != positions[i] || (table.Cols[pos].Type != storage.IntType && table.Cols[pos].Type != storage.Int64Type) {
			return false
		}
	}
	return true
}

// bind returns only the terms the index cannot prove. Preserve whole OR
// expressions and the order of the remaining predicates. Never edit the
// original tree, which can belong to a cached prepared statement.
func (w *integerIndexWindow) bind(expr Expr, columns map[string]int, table *storage.Table) Expr {
	if b, ok := expr.(*Binary); ok {
		switch b.Op {
		case "AND":
			left := w.bind(b.Left, columns, table)
			right := w.bind(b.Right, columns, table)
			switch {
			case left == nil:
				return right
			case right == nil:
				return left
			case left == b.Left && right == b.Right:
				return b
			default:
				return &Binary{Op: "AND", Left: left, Right: right}
			}
		case "=":
			pos, value, found := literalEqualityTerm(b, columns)
			if !found || value == nil {
				return expr
			}
			if pos == w.column {
				if n, ok := integerOperand(value); ok {
					w.bounded = true
					w.Min = max(w.Min, n)
					w.Max = min(w.Max, n)
					return nil
				}
			}
			for i, prev := range w.Prefix {
				if strings.EqualFold(w.Index.Columns[i], table.Cols[pos].Name) {
					if prev != nil {
						cmp, err := compare(prev, value)
						if err != nil || cmp != 0 || isIntegerSQLValue(prev) != isIntegerSQLValue(value) {
							return expr
						}
						return nil
					}
					w.Prefix[i] = value
					return nil
				}
			}
			return expr
		}
	}
	bounds, ok := bindIntegerBounds(expr, columns)
	if !ok || bounds.column != w.column {
		return expr
	}
	w.bounded = true
	w.Min = max(w.Min, bounds.minimum)
	w.Max = min(w.Max, bounds.maximum)
	return nil
}

// Physical values can differ from the declared schema. Check the same
// versioned profile used by numeric seeks, including NULLs for an unbounded
// ORDER BY. A comparison on the range column already excludes NULL keys.
func (w integerIndexWindow) complete(table *storage.Table, allowNulls bool, trailing []int) bool {
	for _, value := range w.Prefix {
		if value == nil {
			return false
		}
	}
	p := numericColumnProfileFor(table)
	allowed := indexInteger
	if w.bounded || allowNulls {
		allowed |= indexNull
	}
	if !p.only(w.column, allowed) {
		return false
	}
	// Only the first sort key is bounded by the walk. A NULL or another
	// encoding in a later key needs the generic SQL comparator.
	for _, pos := range trailing {
		if !p.only(pos, indexInteger) {
			return false
		}
	}
	for i, value := range w.Prefix {
		pos, err := table.ColIndex(w.Index.Columns[i])
		if err != nil {
			return false
		}
		switch value.(type) {
		case int, int64:
			if !p.only(pos, indexInteger|indexNull) {
				return false
			}
		case string:
			if !p.only(pos, indexText|indexNull) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (w integerIndexWindow) describe(plan *simpleSelectPlan) {
	plan.indexName = w.Index.Name
	for i := range w.Prefix {
		plan.indexPredicates = append(plan.indexPredicates, w.Index.Columns[i]+" = ?")
	}
	if w.bounded {
		plan.indexPredicates = append(plan.indexPredicates, w.Index.Columns[len(w.Prefix)]+" BETWEEN ? AND ?")
	}
	plan.filterFullyCovered = true
}

func selectIntegerIndexPage(ctx context.Context, plan *simpleSelectPlan, page *DriverPage) (bool, error) {
	for _, item := range plan.orderBy[1:] {
		if item.Desc != plan.orderBy[0].Desc {
			return false, nil
		}
	}
	var prefix []any
	var rows []int
	if page != nil && plan == &page.plan {
		prefix = page.prefix[:0]
		rows = page.ids[:0]
	}
	window, ok := integerIndexWindowFor(plan.table, plan.colIndex, plan.where, plan.orderCols[0], windowPage, plan.orderCols[1:], prefix)
	if !ok {
		return false, nil
	}
	offset := 0
	if plan.offset != nil {
		offset = max(*plan.offset, 0)
	}
	var err error
	limit, desc := *plan.limit, plan.orderBy[0].Desc
	filtered := window.hasBounds || window.filter != nil
	if filtered {
		if rows == nil {
			rows = make([]int, 0, min(limit, 64))
		}
		err = window.visitMatches(ctx, plan.table, desc, func(id int) (bool, error) {
			if offset > 0 {
				offset--
				return true, nil
			}
			rows = append(rows, id)
			return len(rows) < limit, nil
		})
	} else {
		rows, err = window.PageInto(ctx, desc, offset, limit, rows)
	}
	if err != nil {
		return false, err
	}
	if page != nil && plan == &page.plan {
		plan.indexName = window.Index.Name
		plan.filterFullyCovered = true
	} else {
		window.describe(plan)
	}
	plan.scanType = "INDEX RANGE PAGE"
	plan.orderedIndexPage = true
	plan.rowIDs = rows
	plan.offset = nil // The index consumed it on this execution's private copy.
	plan.residualFilter = filtered
	plan.coveringIndex = !filtered && projectionsCoveredByIndex(plan.projs, window.Index, plan.table)
	plan.estimatedRows = len(rows)
	return true, nil
}
