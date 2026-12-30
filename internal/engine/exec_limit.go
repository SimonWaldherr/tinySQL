package engine

import (
	"slices"
	"strings"
)

// boundedLimitRows caps LIMIT+OFFSET before adding, avoiding integer overflow
// and keeping sorting buffers bounded by the number of available candidates.
func boundedLimitRows(limit, offset *int, available int) int {
	if limit == nil {
		return available
	}
	skip := 0
	if offset != nil {
		skip = min(max(*offset, 0), available)
	}
	return skip + min(max(*limit, 0), available-skip)
}

// simpleLimitZeroPlan resolves schema without seeking indexes or scanning row
// data. In paged storage the caller can supply schema-only metadata, avoiding
// both point-read decoding and full table materialization.
func simpleLimitZeroPlan(env ExecEnv, plan *simpleSelectPlan) (*simpleSelectPlan, bool, error) {
	if err := checkCtx(env.ctx); err != nil {
		return nil, true, err
	}
	// Column errors must not disappear just because no row will be evaluated.
	if err := validateRawColumnRefs(plan.colIndex, plan.where); err != nil {
		return nil, true, err
	}
	for _, p := range plan.projs {
		if err := validateRawColumnRefs(plan.colIndex, p.expr); err != nil {
			return nil, true, err
		}
	}
	for _, e := range plan.orderExprs {
		if err := validateRawColumnRefs(plan.colIndex, e); err != nil {
			return nil, true, err
		}
	}
	resetSimplePlanAccess(plan, 0)
	plan.rowIDs = []int{}
	plan.scanType = "LIMIT ZERO"
	return plan, true, nil
}

// Only called for expressions already accepted by the raw SELECT planner.
func validateRawColumnRefs(cols map[string]int, e Expr) error {
	return markRawColumnRefs(cols, e, nil)
}

// pagedReadColumns returns a physical-column mask for expressions accepted
// by the raw evaluator. A nil mask asks the decoder for the entire row.
func pagedReadColumns(cols map[string]int, width int, exprs ...Expr) []bool {
	used := make([]bool, width)
	for _, e := range exprs {
		if err := markRawColumnRefs(cols, e, used); err != nil {
			// Preserve the evaluator's error timing, including lazy branches.
			return nil
		}
	}
	return used
}

// Any bytes or coordinates retained beyond the projected scan callback
// must be independent of the pager's current leaf and decoding buffers.
func clonePagedValue(value any) any {
	switch v := value.(type) {
	case []byte:
		return slices.Clone(v)
	case []float64:
		return slices.Clone(v)
	}
	return value
}

func markRawColumnRefs(cols map[string]int, e Expr, used []bool) error {
	var children []Expr
	switch ex := e.(type) {
	case nil, *Literal:
		return nil
	case *CaseExpr:
		if err := markRawColumnRefs(cols, ex.Operand, used); err != nil {
			return err
		}
		for _, branch := range ex.Whens {
			if err := markRawColumnRefs(cols, branch.When, used); err != nil {
				return err
			}
			if err := markRawColumnRefs(cols, branch.Then, used); err != nil {
				return err
			}
		}
		return markRawColumnRefs(cols, ex.Else, used)
	case *VarRef:
		key := ex.Lower
		if key == "" {
			key = strings.ToLower(ex.Name)
		}
		pos, ok := cols[key]
		if !ok || (used != nil && (pos < 0 || pos >= len(used))) {
			return unknownColumnErr(ex.Name, columnSuggestion(ex.Name, cols))
		}
		if used != nil {
			used[pos] = true
		}
	case *Unary:
		children = []Expr{ex.Expr}
	case *Binary:
		children = []Expr{ex.Left, ex.Right}
	case *IsNull:
		children = []Expr{ex.Expr}
	case *LikeExpr:
		children = []Expr{ex.Expr, ex.Pattern, ex.Escape}
	case *RegexpExpr:
		children = []Expr{ex.Expr, ex.Pattern}
	case *BetweenExpr:
		children = []Expr{ex.Expr, ex.Lo, ex.Hi}
	case *InExpr:
		if err := markRawColumnRefs(cols, ex.Expr, used); err != nil {
			return err
		}
		children = ex.Values
	case *FuncCall:
		if ex.Name == "ROW_TO_TEXT" {
			for i := range used {
				used[i] = true
			}
		}
		if err := markRawColumnRefs(cols, ex.Filter, used); err != nil {
			return err
		}
		children = ex.Args
	default:
		// Unknown expressions may read columns implicitly.
		for i := range used {
			used[i] = true
		}
	}
	for _, child := range children {
		if err := markRawColumnRefs(cols, child, used); err != nil {
			return err
		}
	}
	return nil
}
