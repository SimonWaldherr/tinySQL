package engine

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Stopping early changes which rows reach a filter. Limit this to direct,
// type-compatible predicates that cannot raise a row-dependent error.
func safePagePredicate(columns map[string]int, profile numericColumnProfile, e Expr) bool {
	column := func(expr Expr) (int, bool) {
		ref, ok := expr.(*VarRef)
		if !ok {
			return 0, false
		}
		pos, found := columns[strings.ToLower(ref.Name)]
		return pos, found
	}
	compatible := func(pos int, value any) bool {
		switch value.(type) {
		case nil:
			return true
		case int, int64:
			return profile.only(pos, indexInteger|indexNull)
		case string:
			return profile.only(pos, indexText|indexNull)
		}
		return false
	}
	switch x := e.(type) {
	case *Binary:
		if x.Op == "AND" || x.Op == "OR" {
			return safePagePredicate(columns, profile, x.Left) && safePagePredicate(columns, profile, x.Right)
		}
		pos, v, ok := literalEqualityTerm(x, columns)
		return ok && isComparisonOp(x.Op) && compatible(pos, v)
	case *BetweenExpr:
		bounds, ok := bindIntegerBounds(x, columns)
		return ok && profile.only(bounds.column, indexInteger|indexNull)
	case *InExpr:
		pos, ok := column(x.Expr)
		if !ok || x.Subquery {
			return false
		}
		for _, arg := range x.Values {
			lit, ok := arg.(*Literal)
			if !ok || !compatible(pos, lit.Val) {
				return false
			}
		}
		return true
	case *LikeExpr:
		pos, ok := column(x.Expr)
		pat, literal := x.Pattern.(*Literal)
		if !ok || !literal || x.Escape != nil || x.GlobStyle {
			return false
		}
		_, text := pat.Val.(string)
		return text && profile.only(pos, indexText|indexNull)
	case *IsNull:
		_, ok := column(x.Expr)
		return ok
	}
	return false
}

// Walk rows in key order. Only keys reverse for DESC, never their posting
// lists. A persisted index may still contain unsorted legacy postings.
func (w integerIndexWindow) visitMatches(ctx context.Context, table *storage.Table, desc bool, visit func(int) (bool, error)) error {
	var failure error
	var scratch []int
	seen := 0
	err := w.Visit(ctx, desc, func(ids []int, sorted bool) bool {
		if !sorted && !slices.IsSorted(ids) {
			scratch = append(scratch[:0], ids...)
			slices.Sort(scratch)
			ids = scratch
		}
		for _, id := range ids {
			if seen&255 == 0 {
				if failure = checkCtx(ctx); failure != nil {
					return false
				}
			}
			seen++
			if id < 0 || id >= len(table.Rows) {
				failure = fmt.Errorf("index %q returned invalid row id %d", w.Index.Name, id)
				return false
			}
			if w.hasBounds {
				b := w.bounds
				row := table.Rows[id]
				if b.column >= len(row) {
					continue
				}
				n, ok := integerOperand(row[b.column])
				if !ok || n < b.minimum || n > b.maximum {
					continue
				}
			} else if w.filter != nil {
				var match bool
				match, failure = w.filter(table.Rows[id])
				if failure != nil {
					return false
				}
				if !match {
					continue
				}
			}
			var more bool
			more, failure = visit(id)
			if failure != nil || !more {
				return false
			}
		}
		return true
	})
	if err != nil {
		return err
	}
	return failure
}
