// Compiling a WHERE clause into a closure over stored rows.
//
// Each builder returns a filter specialised for the shapes it recognises —
// column against literal, integer comparison, compiled LIKE, IN over a value
// set — and falls back to the generic expression evaluator for anything it does
// not. A nil filter means "not compilable", which disqualifies the fast path
// rather than producing a wrong answer.
package engine

import (
	"cmp"
	"fmt"
	"math/bits"
	"strconv"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
)

// bindSimplePlanClock runs only on an execution-private plan. Cached filters
// may capture their own synthetic plan, so clock and archive predicates must
// instead evaluate against this execution's state.
func bindSimplePlanClock(plan *simpleSelectPlan, env ExecEnv) {
	plan.now = envNow(env)
	plan.ctx, plan.statementCache = env.ctx, env.subqueryCache
	if rawExprUsesStatementState(plan.where) {
		plan.filter = buildRawClockFilter(plan, plan.where)
	}
}

func buildRawClockFilter(plan *simpleSelectPlan, e Expr) func([]any) (bool, error) {
	if !rawExprUsesStatementState(e) {
		return buildRawFilter(plan.colIndex, e)
	}
	if ex, ok := e.(*Binary); ok && (ex.Op == "AND" || ex.Op == "OR") {
		left := buildRawClockFilter(plan, ex.Left)
		right := buildRawClockFilter(plan, ex.Right)
		if ex.Op == "AND" {
			// Match the existing filter compiler's preference for a cheap
			// specialized conjunct before an expensive expression fallback.
			if rawExprUsesStatementState(ex.Left) && !rawExprUsesStatementState(ex.Right) && buildRawFilterSpecialized(plan.colIndex, ex.Right) != nil {
				left, right = right, left
			}
			return func(raw []any) (bool, error) {
				match, err := left(raw)
				if err != nil || !match {
					return false, err
				}
				return right(raw)
			}
		}
		return func(raw []any) (bool, error) {
			match, err := left(raw)
			if err != nil || match {
				return match, err
			}
			return right(raw)
		}
	}
	return func(raw []any) (bool, error) {
		value, err := evalRawExpr(plan, raw, e)
		return toTri(value) == tvTrue, err
	}
}

func rawExprUsesStatementState(e Expr) bool {
	switch ex := e.(type) {
	case *FuncCall:
		if rawExprUsesStatementState(ex.Filter) {
			return true
		}
		name := strings.ToUpper(ex.Name)
		for _, arg := range ex.Args {
			if rawExprUsesStatementState(arg) {
				return true
			}
		}
		switch name {
		case "MBTILES_TILE", "NOW", "GETDATE", "TODAY", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP",
			"IN_PERIOD", "RECENCY_SCORE", "RAG_HYBRID_SCORE", "RAG_RANK_SCORE":
			return true
		case "DATE", "TIME", "DATETIME", "JULIANDAY", "UNIXEPOCH", "STRFTIME":
			valueIndex := 0
			if name == "STRFTIME" {
				valueIndex = 1
			}
			if len(ex.Args) <= valueIndex {
				return true
			}
			if literal, ok := ex.Args[valueIndex].(*Literal); ok && !literal.Parameter {
				text, _ := literal.Val.(string)
				return strings.EqualFold(strings.TrimSpace(text), "now")
			}
			return true
		}
	case *CaseExpr:
		if rawExprUsesStatementState(ex.Operand) || rawExprUsesStatementState(ex.Else) {
			return true
		}
		for _, branch := range ex.Whens {
			if rawExprUsesStatementState(branch.When) || rawExprUsesStatementState(branch.Then) {
				return true
			}
		}
	case *Unary:
		return rawExprUsesStatementState(ex.Expr)
	case *Binary:
		return rawExprUsesStatementState(ex.Left) || rawExprUsesStatementState(ex.Right)
	case *IsNull:
		return rawExprUsesStatementState(ex.Expr)
	case *LikeExpr:
		return rawExprUsesStatementState(ex.Expr) || rawExprUsesStatementState(ex.Pattern) || rawExprUsesStatementState(ex.Escape)
	case *RegexpExpr:
		return rawExprUsesStatementState(ex.Expr) || rawExprUsesStatementState(ex.Pattern)
	case *BetweenExpr:
		return rawExprUsesStatementState(ex.Expr) || rawExprUsesStatementState(ex.Lo) || rawExprUsesStatementState(ex.Hi)
	case *InExpr:
		if rawExprUsesStatementState(ex.Expr) {
			return true
		}
		for _, value := range ex.Values {
			if rawExprUsesStatementState(value) {
				return true
			}
		}
	}
	return false
}

// combineAndConjuncts is the inverse of flattenAndConjuncts: it rebuilds a
// left-associative AND chain from a conjunct list, or nil for an empty list
// (buildRawFilter/buildRawFilterSpecialized both treat a nil expression as
// "always true").
func combineAndConjuncts(exprs []Expr) Expr {
	if len(exprs) == 0 {
		return nil
	}
	out := exprs[0]
	for _, x := range exprs[1:] {
		out = &Binary{Op: "AND", Left: out, Right: x}
	}
	return out
}

// rowToTextLikeMatcher recognizes `ROW_TO_TEXT() LIKE 'literal'` (optionally
// NOT LIKE / ILIKE) and compiles its pattern into a plain string matcher.
// GLOB patterns and an explicit ESCAPE clause are left to the general path —
// both are rare for this idiom and not worth the extra cases here.
func rowToTextLikeMatcher(e Expr) (func(string) bool, bool) {
	like, ok := e.(*LikeExpr)
	if !ok || like.GlobStyle || like.Escape != nil {
		return nil, false
	}
	call, ok := like.Expr.(*FuncCall)
	if !ok || call.Name != "ROW_TO_TEXT" || len(call.Args) != 0 {
		return nil, false
	}
	lit, ok := like.Pattern.(*Literal)
	if !ok || lit.Parameter {
		return nil, false
	}
	pattern, ok := lit.Val.(string)
	if !ok {
		return nil, false
	}
	match := compileLikeStringMatcher(pattern, like.CaseInsensitive)
	if like.Negate {
		return func(s string) bool { return !match(s) }, true
	}
	return match, true
}

// buildRawRowToTextAndFilter detects 2+ `ROW_TO_TEXT() LIKE 'term'` conjuncts
// within an AND chain and compiles them into a single pass: the whole-row
// text is built once per row and checked against every term, rather than
// once per term (each of which previously fell through to
// buildRawExprFilter and independently rebuilt the concatenated row text —
// O(terms) rebuilds of O(columns) work per row instead of one). Any other
// conjuncts in the chain (plain column predicates, etc.) are compiled
// separately through the normal buildRawFilter path and checked afterward.
// Returns nil when fewer than 2 such conjuncts are present, leaving
// buildRawFilterSpecialized/buildRawExprFilter to handle the expression as
// before.
func buildRawRowToTextAndFilter(colIndex map[string]int, e Expr) func([]any) (bool, error) {
	if binary, ok := e.(*Binary); !ok || binary.Op != "AND" {
		return nil
	}
	var scratch [8]Expr
	conjuncts := appendAndConjuncts(scratch[:0], e)
	var matchers []func(string) bool
	// Compact in place. The write position never passes the current input.
	rest := conjuncts[:0]
	for _, c := range conjuncts {
		if m, ok := rowToTextLikeMatcher(c); ok {
			matchers = append(matchers, m)
		} else {
			rest = append(rest, c)
		}
	}
	if len(matchers) < 2 {
		return nil
	}
	restFilter := buildRawFilter(colIndex, combineAndConjuncts(rest))
	if restFilter == nil {
		// Some remaining conjunct can't run on the raw path (e.g. a
		// subquery); abandon this optimization and let the caller fall
		// back to the slower but always-correct per-conjunct compilation.
		return nil
	}
	cols := rawRowTextColumns(colIndex)
	return func(raw []any) (bool, error) {
		text := rawRowToText(cols, raw)
		for _, m := range matchers {
			if !m(text) {
				return false, nil
			}
		}
		return restFilter(raw)
	}
}

// buildRawFilterSpecialized compiles the predicate forms with dedicated,
// type-specialized closures (column/literal comparisons, LIKE with literal
// pattern, IN lists, ...). Returns nil for anything else. AND/OR use this
// distinction as a cost signal: a specialized side is cheap (a raw slice
// access plus a comparison) and runs first, while an expression that only
// evaluates through the evalRawExpr fallback (typically a function call
// such as a vector distance) runs second, only on rows that survive.
// Column BETWEEN parses into Binary comparisons; explicit BetweenExpr nodes
// retain the expression evaluator's NULL, NaN and mixed-type semantics.
func buildRawFilterSpecialized(colIndex map[string]int, e Expr) func([]any) (bool, error) {
	if e == nil {
		return func([]any) (bool, error) { return true, nil }
	}
	switch ex := e.(type) {
	case *VarRef:
		return buildRawFilterVarRef(colIndex, ex)
	case *Unary:
		return buildRawFilterUnary(colIndex, ex)
	case *IsNull:
		return buildRawFilterIsNull(colIndex, ex)
	case *Binary:
		return buildRawFilterBinary(colIndex, ex)
	case *LikeExpr:
		return buildRawFilterLike(colIndex, ex)
	case *RegexpExpr:
		return buildRawFilterRegexp(colIndex, ex)
	case *InExpr:
		return buildRawFilterIn(colIndex, ex)
	case *FuncCall:
		return buildRawFilterFuncCall(colIndex, ex)
	}
	return nil
}

// buildRawExprFilter wraps an arbitrary raw-evaluable expression as a filter,
// using the same truthiness conversion (toTri == tvTrue) as the AND/OR
// fallback paths so three-valued logic matches the general evaluator.
// Returns nil when the expression cannot run on raw rows.
func buildRawExprFilter(colIndex map[string]int, e Expr) func([]any) (bool, error) {
	if !isSimpleRawExpr(e) || exprHasRowAwareFuncCall(e) {
		return nil
	}
	// simplePlanCacheSafe excludes parameterized LIKE and IN. Bind them
	// once per scan here, preserving the original AND/OR evaluation order.
	if filter := bindScanPredicate(colIndex, e); filter != nil {
		return filter
	}
	if filter := buildRawConversionFilter(colIndex, e); filter != nil {
		return filter
	}
	if filter := buildRawTrimComparisonFilter(colIndex, e); filter != nil {
		return filter
	}
	if filter := buildRawTextLiteralFilter(colIndex, e); filter != nil {
		return filter
	}
	if binary, ok := e.(*Binary); ok && isComparisonOp(binary.Op) {
		if filter := compileRawNumericComparisonFilter(colIndex, binary); filter != nil {
			return filter
		}
	}
	if in, ok := e.(*InExpr); ok {
		if filter := compileNumericInFilter(colIndex, in); filter != nil {
			return filter
		}
	}
	if between, ok := e.(*BetweenExpr); ok {
		if filter := buildRawFilterBetween(colIndex, between); filter != nil {
			return filter
		}
	}
	if value := compileRawValue(colIndex, e); value != nil {
		return func(raw []any) (bool, error) {
			v, err := value(raw)
			return toTri(v) == tvTrue, err
		}
	}
	// Eager, not lazy: this plan is captured by the closure below, and that
	// closure can end up in a cached plan template (see
	// loadSimpleSelectPlanTemplate) shared by concurrently executing
	// statements. Building rowTextCols on first use would then be a write
	// from two goroutines at once.
	plan := &simpleSelectPlan{colIndex: colIndex, rowTextCols: rawRowTextColumns(colIndex)}
	return func(raw []any) (bool, error) {
		v, err := evalRawExpr(plan, raw, e)
		if err != nil {
			return false, err
		}
		return toTri(v) == tvTrue, nil
	}
}

func buildRawFilterVarRef(colIndex map[string]int, ex *VarRef) func([]any) (bool, error) {
	key := ex.Lower
	if key == "" {
		key = strings.ToLower(ex.Name)
	}
	colIdx, ok := colIndex[key]
	if !ok {
		return nil
	}
	return func(raw []any) (bool, error) { return truthy(raw[colIdx]), nil }
}

func buildRawFilterUnary(colIndex map[string]int, ex *Unary) func([]any) (bool, error) {
	if ex.Op != "NOT" {
		return nil
	}
	if nullTest, ok := ex.Expr.(*IsNull); ok {
		if filter := buildRawFilterIsNull(colIndex, &IsNull{Expr: nullTest.Expr, Negate: !nullTest.Negate}); filter != nil {
			return filter
		}
	}
	if ref, ok := ex.Expr.(*VarRef); ok {
		key := ref.Lower
		if key == "" {
			key = strings.ToLower(ref.Name)
		}
		if column, ok := colIndex[key]; ok {
			return func(raw []any) (bool, error) {
				if column < 0 || column >= len(raw) {
					return false, fmt.Errorf("column %q is out of range", ref.Name)
				}
				// UNKNOWN stays excluded; only SQL FALSE becomes TRUE.
				return toTri(raw[column]) == tvFalse, nil
			}
		}
	}
	// ISNULL always returns a boolean, so its negation can safely share the
	// direct IS NOT NULL column check without collapsing SQL UNKNOWN.
	if call, ok := ex.Expr.(*FuncCall); ok && call.Name == "ISNULL" && call.Over == nil && len(call.Args) == 1 {
		if filter := buildRawFilterIsNull(colIndex, &IsNull{Expr: call.Args[0], Negate: true}); filter != nil {
			return filter
		}
	}
	// NOT must implement three-valued logic: NOT(unknown) stays unknown
	// (row excluded), not "not false" = true. The specialized
	// comparison/LIKE/IN filters compile to a plain bool that intentionally
	// collapses a NULL-involving predicate to false — safe when applied
	// directly (both false and unknown exclude the row the same way), but
	// wrong once negated, since !false == true loses the distinction.
	// evalRawExpr's own NOT case already implements this correctly via
	// toTri/triNot, so delegate to it instead of negating a collapsed bool.
	return buildRawExprFilter(colIndex, ex)
}

func buildRawFilterIsNull(colIndex map[string]int, ex *IsNull) func([]any) (bool, error) {
	innerRef, ok := ex.Expr.(*VarRef)
	if !ok {
		return buildRawNullExpressionFilter(colIndex, ex)
	}
	colIdx, ok := colIndex[strings.ToLower(innerRef.Name)]
	if !ok {
		return nil
	}
	if ex.Negate {
		return func(raw []any) (bool, error) { return raw[colIdx] != nil, nil }
	}
	return func(raw []any) (bool, error) { return raw[colIdx] == nil, nil }
}

func buildRawFilterBinary(colIndex map[string]int, ex *Binary) func([]any) (bool, error) {
	switch ex.Op {
	case "AND":
		return buildRawAndFilter(colIndex, ex.Left, ex.Right)
	case "OR":
		return buildRawOrFilter(colIndex, ex.Left, ex.Right)
	default:
		if isComparisonOp(ex.Op) {
			return buildRawComparisonFilter(colIndex, ex)
		}
		return nil
	}
}

func buildRawAndFilter(colIndex map[string]int, leftExpr, rightExpr Expr) func([]any) (bool, error) {
	if filter := buildRawRangeFilter(colIndex, leftExpr, rightExpr, false); filter != nil {
		return filter
	}
	left := buildRawFilterSpecialized(colIndex, leftExpr)
	right := buildRawFilterSpecialized(colIndex, rightExpr)
	if left != nil && right != nil {
		return func(raw []any) (bool, error) {
			l, err := left(raw)
			if err != nil || !l {
				return false, err
			}
			return right(raw)
		}
	}
	if left == nil && right == nil {
		// Neither side compiles to a specialized filter (e.g. two
		// function-call predicates). Run both through the expression
		// fallback, left first, so the plan still avoids the Row-map
		// evaluator.
		lf := buildRawExprFilter(colIndex, leftExpr)
		rf := buildRawExprFilter(colIndex, rightExpr)
		if lf == nil || rf == nil {
			return nil
		}
		return func(raw []any) (bool, error) {
			l, err := lf(raw)
			if err != nil || !l {
				return false, err
			}
			return rf(raw)
		}
	}

	// Exactly one side compiled. The specialized side is cheap (raw slice
	// access + comparison), so it runs first regardless of written order;
	// the expression side runs only on surviving rows. The fallback
	// evaluates via evalRawExpr(plan, raw, expr). Unsupported row-aware
	// functions still force the general evaluator; ROW_TO_TEXT has a raw
	// implementation with precomputed column indexes and is safe here.
	if left == nil {
		if exprHasRowAwareFuncCall(leftExpr) {
			return nil
		}
		return buildRawAndFilterWithFallback(colIndex, leftExpr, right)
	}
	if exprHasRowAwareFuncCall(rightExpr) {
		return nil
	}
	return buildRawAndFilterWithFallback(colIndex, rightExpr, left)
}

func buildRawAndFilterWithFallback(colIndex map[string]int, expr Expr, fastFilter func([]any) (bool, error)) func([]any) (bool, error) {
	// A compilable sibling does not make this expression raw-evaluable.
	// In particular, subqueries must force the complete predicate back to
	// the general evaluator, even when the other side is a simple comparison.
	fallback := buildRawExprFilter(colIndex, expr)
	if fallback == nil {
		return nil
	}
	return func(raw []any) (bool, error) {
		fast, err := fastFilter(raw)
		if err != nil || !fast {
			return false, err
		}
		return fallback(raw)
	}
}

func buildRawOrFilter(colIndex map[string]int, leftExpr, rightExpr Expr) func([]any) (bool, error) {
	if filter := buildRawRangeFilter(colIndex, leftExpr, rightExpr, true); filter != nil {
		return filter
	}
	if filter := buildRawEqualityOrFilter(colIndex, leftExpr, rightExpr); filter != nil {
		return filter
	}
	if filter := bindSubstringAlternatives(colIndex, leftExpr, rightExpr); filter != nil {
		return filter
	}
	left := buildRawFilterSpecialized(colIndex, leftExpr)
	right := buildRawFilterSpecialized(colIndex, rightExpr)
	if left != nil && right != nil {
		return func(raw []any) (bool, error) {
			l, err := left(raw)
			if err != nil {
				return false, err
			}
			if l {
				return true, nil
			}
			return right(raw)
		}
	}
	if left == nil && right == nil {
		// See the matching comment in buildRawAndFilter.
		lf := buildRawExprFilter(colIndex, leftExpr)
		rf := buildRawExprFilter(colIndex, rightExpr)
		if lf == nil || rf == nil {
			return nil
		}
		return func(raw []any) (bool, error) {
			l, err := lf(raw)
			if err != nil {
				return false, err
			}
			if l {
				return true, nil
			}
			return rf(raw)
		}
	}

	// See the matching comment in buildRawAndFilter: the specialized (cheap)
	// side short-circuits first. Unsupported row-aware functions still use the
	// general evaluator, while ROW_TO_TEXT is safe on the raw path.
	if left == nil {
		if exprHasRowAwareFuncCall(leftExpr) {
			return nil
		}
		return buildRawOrFilterWithFallback(colIndex, leftExpr, right)
	}
	if exprHasRowAwareFuncCall(rightExpr) {
		return nil
	}
	return buildRawOrFilterWithFallback(colIndex, rightExpr, left)

}

// A disjunction of constant equalities on one column can probe the same
// membership sets as IN. WHERE excludes both UNKNOWN and FALSE. Keep bound
// literals and other predicates on their normal paths so rebinding and error
// evaluation still work.
func buildRawEqualityOrFilter(columns map[string]int, left, right Expr) func([]any) (bool, error) {
	var scratch [8]any
	values := scratch[:0]
	column := -1
	// Limit both work and recursion when testing a large or mixed OR tree.
	const maxAlternatives = 64
	budget := 2*maxAlternatives - 2
	if !appendRawEqualityAlternatives(columns, left, &column, &values, &budget) ||
		!appendRawEqualityAlternatives(columns, right, &column, &values, &budget) || len(values) == 0 {
		return nil
	}
	return buildInFilter(column, values, false)
}

func appendRawEqualityAlternatives(columns map[string]int, expr Expr, column *int, values *[]any, budget *int) bool {
	if *budget == 0 {
		return false
	}
	*budget = *budget - 1
	binary, ok := expr.(*Binary)
	if !ok {
		return false
	}
	if binary.Op == "OR" {
		return appendRawEqualityAlternatives(columns, binary.Left, column, values, budget) &&
			appendRawEqualityAlternatives(columns, binary.Right, column, values, budget)
	}
	if binary.Op != "=" {
		return false
	}
	ref, ok := binary.Left.(*VarRef)
	literal, literalOK := binary.Right.(*Literal)
	if !ok || !literalOK {
		ref, ok = binary.Right.(*VarRef)
		literal, literalOK = binary.Left.(*Literal)
	}
	if !ok || !literalOK || literal.Parameter {
		return false
	}
	index, ok := columns[strings.ToLower(ref.Name)]
	if !ok || index < 0 || (*column >= 0 && *column != index) {
		return false
	}
	*column = index
	if literal.Val != nil {
		*values = append(*values, literal.Val)
	}
	return true
}

func buildRawOrFilterWithFallback(colIndex map[string]int, expr Expr, fastFilter func([]any) (bool, error)) func([]any) (bool, error) {
	// Share the same admissibility checks as the standalone fallback and
	// buildRawAndFilterWithFallback; OR cannot evaluate subqueries on raw rows.
	fallback := buildRawExprFilter(colIndex, expr)
	if fallback == nil {
		return nil
	}
	return func(raw []any) (bool, error) {
		fast, err := fastFilter(raw)
		if err != nil || fast {
			return fast, err
		}
		return fallback(raw)
	}
}

func buildRawComparisonFilter(colIndex map[string]int, ex *Binary) func([]any) (bool, error) {
	if ref, ok := ex.Left.(*VarRef); ok {
		if lit, ok := ex.Right.(*Literal); ok {
			if colIdx, ok := colIndex[strings.ToLower(ref.Name)]; ok {
				if lit.Parameter {
					return buildBoundLiteralFilter(colIdx, ex.Op, lit)
				}
				return buildColLiteralFilter(colIdx, ex.Op, lit.Val)
			}
		}
		if value, ok := signedNumericLiteral(ex.Right); ok && !exprContainsBoundParameter(ex.Right) {
			if colIdx, found := colIndex[strings.ToLower(ref.Name)]; found {
				return buildSignedComparisonFilter(colIdx, ex.Op, value, false)
			}
		}
	}
	if lit, ok := ex.Left.(*Literal); ok {
		if ref, ok := ex.Right.(*VarRef); ok {
			if colIdx, ok := colIndex[strings.ToLower(ref.Name)]; ok {
				if lit.Parameter {
					return buildBoundLiteralFilter(colIdx, reverseComparisonOp(ex.Op), lit)
				}
				return buildColLiteralFilter(colIdx, reverseComparisonOp(ex.Op), lit.Val)
			}
		}
	}
	if ref, ok := ex.Right.(*VarRef); ok {
		if value, ok := signedNumericLiteral(ex.Left); ok && !exprContainsBoundParameter(ex.Left) {
			if colIdx, found := colIndex[strings.ToLower(ref.Name)]; found {
				return buildSignedComparisonFilter(colIdx, ex.Op, value, true)
			}
		}
	}
	if lRef, ok := ex.Left.(*VarRef); ok {
		if rRef, ok := ex.Right.(*VarRef); ok {
			lIdx, lok := colIndex[strings.ToLower(lRef.Name)]
			rIdx, rok := colIndex[strings.ToLower(rRef.Name)]
			if lok && rok {
				return buildColColFilter(lIdx, ex.Op, rIdx)
			}
		}
	}
	return nil
}

// Fold only unary evaluation. Use the original comparison routine and operand
// order to preserve NULL, NaN, decimal and incomparable-type behavior.
func buildSignedComparisonFilter(colIdx int, op string, value any, constantLeft bool) func([]any) (bool, error) {
	return func(raw []any) (bool, error) {
		left, right := raw[colIdx], value
		if constantLeft {
			left, right = right, left
		}
		result, err := evalComparisonBinary(op, left, right)
		return toTri(result) == tvTrue, err
	}
}

// orderedCompareOp applies op to an already-typed ordered pair, shared by
// buildBoundLiteralFilter's per-type fast paths below.
func orderedCompareOp[T cmp.Ordered](a, b T, op string) (bool, error) {
	switch op {
	case "<":
		return a < b, nil
	case "<=":
		return a <= b, nil
	case ">":
		return a > b, nil
	case ">=":
		return a >= b, nil
	default:
		return false, fmt.Errorf("unsupported comparison operator %q", op)
	}
}

// buildBoundLiteralFilter reads the current parameter value on every call.
// Prepared statements mutate Literal.Val under their statement mutex, while
// the cached plan shape and closure stay immutable.
func buildBoundLiteralFilter(colIdx int, op string, literal *Literal) func([]any) (bool, error) {
	return func(raw []any) (bool, error) {
		a, b := raw[colIdx], literal.Val
		if a == nil || b == nil {
			return false, nil
		}
		switch op {
		case "=":
			return rawEqual(a, b), nil
		case "!=", "<>":
			return !rawEqual(a, b), nil
		}
		// literal.Val changes on every call -- it is the bound parameter --
		// so it cannot be specialized once at compile time the way
		// buildColLiteralFilter's fixed-literal closures are. This inline
		// type switch is still far cheaper than compare()'s nested dispatch
		// (compare -> compareInt/compareInt64/compareFloat -> numeric(b)):
		// profiling a bound-parameter spatial range seek (a prepared query
		// re-executed with new bounds per call, e.g. a viewport/bounding-box
		// query) showed that nested dispatch as a dominant cost of the
		// residual-filter recheck. Integer pairs stay in their integer width
		// (matching compareInt/compareInt64's own "no float64 conversion for
		// same-kind comparisons" precision guarantee) instead of widening
		// through float64 the way numericFast would; float64 on either side
		// widens the other, matching compareFloat. Anything else (decimal,
		// time.Time, []byte, mixed non-numeric types) falls through to the
		// general comparator, unchanged.
		switch av := a.(type) {
		case float64:
			switch bv := b.(type) {
			case float64:
				return orderedCompareOp(av, bv, op)
			case int:
				return orderedCompareOp(av, float64(bv), op)
			case int64:
				return orderedCompareOp(av, float64(bv), op)
			}
		case int:
			switch bv := b.(type) {
			case int:
				return orderedCompareOp(int64(av), int64(bv), op)
			case int64:
				return orderedCompareOp(int64(av), bv, op)
			case float64:
				return orderedCompareOp(float64(av), bv, op)
			}
		case int64:
			switch bv := b.(type) {
			case int64:
				return orderedCompareOp(av, bv, op)
			case int:
				return orderedCompareOp(av, int64(bv), op)
			case float64:
				return orderedCompareOp(float64(av), bv, op)
			}
		case string:
			if bv, ok := b.(string); ok {
				return orderedCompareOp(av, bv, op)
			}
		}
		comparison, err := compare(a, b)
		if err != nil {
			return false, err
		}
		switch op {
		case "<":
			return comparison < 0, nil
		case "<=":
			return comparison <= 0, nil
		case ">":
			return comparison > 0, nil
		case ">=":
			return comparison >= 0, nil
		default:
			return false, fmt.Errorf("unsupported comparison operator %q", op)
		}
	}
}

// Only use these matchers when the plan will not outlive the bindings.
func bindScanPredicate(columns map[string]int, expr Expr) func([]any) (bool, error) {
	switch ex := expr.(type) {
	case *LikeExpr:
		return bindScanLike(columns, ex)
	case *InExpr:
		return bindColumnIn(columns, ex, true)
	}
	return nil
}

func bindScanLike(columns map[string]int, ex *LikeExpr) func([]any) (bool, error) {
	pat, ok := ex.Pattern.(*Literal)
	if !ok || ex.GlobStyle || ex.Escape != nil {
		return nil
	}
	input, insensitive := ex.Expr, ex.CaseInsensitive
	// LOWER(x) LIKE a lowercase pattern has the same semantics as ILIKE.
	// Keep uppercase case-sensitive patterns unchanged.
	if call, ok := input.(*FuncCall); ok && call.Name == "LOWER" && len(call.Args) == 1 && call.Over == nil && call.Filter == nil {
		if pattern, ok := pat.Val.(string); ok && pattern == strings.ToLower(pattern) {
			input, insensitive = call.Args[0], true
		}
	}
	value := compileRawValue(columns, input)
	if value == nil {
		return nil
	}
	var match func(string) bool
	if pat.Val != nil {
		match = compileCachedLikeMatcher(valueText(pat.Val), insensitive)
	}
	return func(raw []any) (bool, error) {
		v, err := value(raw)
		if err != nil || v == nil || match == nil {
			return false, err
		}
		return match(valueText(v)) != ex.Negate, nil
	}
}

func buildRawFilterLike(colIndex map[string]int, ex *LikeExpr) func([]any) (bool, error) {
	ref, isRef := ex.Expr.(*VarRef)
	if !isRef {
		return nil
	}
	colIdx, ok := colIndex[strings.ToLower(ref.Name)]
	if !ok {
		return nil
	}
	pat, isLit := ex.Pattern.(*Literal)
	if !isLit || pat.Parameter {
		return nil
	}
	pattern, isStr := pat.Val.(string)
	if !isStr {
		return nil
	}
	if ex.GlobStyle {
		return buildCompiledGlobFilter(colIdx, pattern, ex.CaseInsensitive, ex.Negate)
	}
	if ex.Escape != nil {
		return nil
	}
	if ex.CaseInsensitive {
		return buildCompiledILikeFilter(colIdx, pattern, ex.Negate)
	}
	return buildCompiledLikeFilter(colIdx, pattern, ex.Negate)
}

func buildRawFilterRegexp(colIndex map[string]int, ex *RegexpExpr) func([]any) (bool, error) {
	ref, isRef := ex.Expr.(*VarRef)
	if !isRef {
		return nil
	}
	colIdx, ok := colIndex[strings.ToLower(ref.Name)]
	if !ok {
		return nil
	}
	pat, isLit := ex.Pattern.(*Literal)
	if !isLit || pat.Parameter {
		return nil
	}
	pattern, isStr := pat.Val.(string)
	if !isStr {
		return nil
	}
	if ex.SimilarTo {
		pattern = similarToRegexp(pattern)
	}
	// Bind the shared boolean matcher once; parameters remain dynamic.
	match, err := compileCachedRegexpMatcher(pattern)
	if err != nil {
		return nil
	}
	negate := ex.Negate
	return func(raw []any) (bool, error) {
		if raw[colIdx] == nil {
			return false, nil
		}
		matched := match(valueText(raw[colIdx]))
		if negate {
			return !matched, nil
		}
		return matched, nil
	}
}

// buildRawFilterFuncCall dispatches specialized raw-path compilation for
// function-call predicates. Returns nil (falling back to the generic
// evalFuncCall-based path) for any function it doesn't recognize.
func buildRawFilterFuncCall(colIndex map[string]int, ex *FuncCall) func([]any) (bool, error) {
	switch ex.Name {
	case "ISNULL":
		if ex.Over == nil && len(ex.Args) == 1 {
			return buildRawFilterIsNull(colIndex, &IsNull{Expr: ex.Args[0]})
		}
		return nil
	case "REGEXP_MATCH":
		return buildRawFilterRegexpMatch(colIndex, ex)
	case "CONTAINS_ALL", "CONTAINS_ANY":
		return buildRawFilterContains(colIndex, ex)
	case "FTS_MATCH":
		return buildRawFilterFTSMatch(colIndex, ex)
	}
	return nil
}

// buildRawFilterRegexpMatch binds constant patterns once per filter instead
// of dispatching the function and looking up the pattern for every row.
// Parameters and invalid patterns retain generic evaluation, including its
// lazy error behavior for NULL inputs.
func buildRawFilterRegexpMatch(colIndex map[string]int, ex *FuncCall) func([]any) (bool, error) {
	if len(ex.Args) != 2 {
		return nil
	}
	ref, ok := ex.Args[0].(*VarRef)
	if !ok {
		return nil
	}
	col, ok := colIndex[strings.ToLower(ref.Name)]
	if !ok {
		return nil
	}
	literal, ok := ex.Args[1].(*Literal)
	if !ok || literal.Parameter {
		return nil
	}
	pattern, ok := literal.Val.(string)
	if !ok {
		return nil
	}
	match, err := compileCachedRegexpMatcher(pattern)
	if err != nil {
		return nil
	}
	return func(raw []any) (bool, error) {
		if raw[col] == nil {
			return false, nil
		}
		return match(valueText(raw[col])), nil
	}
}

// buildRawFilterFTSMatch specializes the overwhelmingly common simple search
// shape `FTS_MATCH(text_column, 'term OR term')`. The general FTS evaluator
// needs a token slice and frequency map because it also supports phrases,
// prefixes and arbitrary boolean trees. A disjunction of literal terms needs
// neither: it can stop while scanning the text at the first matching token.
// More expressive queries deliberately retain the general evaluator.
func buildRawFilterFTSMatch(colIndex map[string]int, ex *FuncCall) func([]any) (bool, error) {
	if len(ex.Args) != 2 {
		return nil
	}
	ref, ok := ex.Args[0].(*VarRef)
	if !ok {
		return nil
	}
	col, ok := colIndex[strings.ToLower(ref.Name)]
	if !ok {
		return nil
	}
	query, ok := ex.Args[1].(*Literal)
	if !ok {
		return nil
	}
	queryText, ok := query.Val.(string)
	if !ok {
		return nil
	}
	terms, ok := ftsLiteralORTerms(parseCachedFTSQuery(queryText))
	if !ok {
		return nil
	}
	return func(raw []any) (bool, error) {
		if col >= len(raw) || raw[col] == nil {
			return false, nil
		}
		return ftsAnyLiteralTermMatch(ftsValueToString(raw[col]), terms), nil
	}
}

// A nonempty term without spaces cannot span ROW_TO_TEXT's column
// separator. Track outstanding terms per row so each column is formatted
// at most once and a shared plan never retains mutable match state.
func buildColumnContains(cols []int, terms []string, all bool) func([]any) (bool, error) {
	if len(terms) > 64 {
		return nil
	}
	var numeric uint64
	for i, term := range terms {
		if term == "" || strings.Contains(term, " ") {
			return nil
		}
		// Include exponent notation and the lowercase forms of NaN and ±Inf.
		if strings.Trim(term, "0123456789+-.einaf") == "" {
			numeric |= uint64(1) << i
		}
	}
	initial := uint64(1)<<len(terms) - 1
	return func(raw []any) (bool, error) {
		pending := initial
		var buf [32]byte
		for _, col := range cols {
			if col < 0 || col >= len(raw) || raw[col] == nil {
				continue
			}
			mask := pending
			switch raw[col].(type) {
			case int, int64, float64:
				mask &= numeric
				if mask == 0 {
					continue
				}
			}
			// Match valueText's formatting without retaining numeric strings.
			var text string
			switch v := raw[col].(type) {
			case int:
				text = string(strconv.AppendInt(buf[:0], int64(v), 10))
			case int64:
				text = string(strconv.AppendInt(buf[:0], v, 10))
			case float64:
				text = strings.ToLower(string(strconv.AppendFloat(buf[:0], v, 'g', -1, 64)))
			default:
				text = strings.ToLower(valueText(v))
			}
			for ; mask != 0; mask &= mask - 1 {
				i := bits.TrailingZeros64(mask)
				if strings.Contains(text, terms[i]) {
					if !all {
						return true, nil
					}
					pending &^= uint64(1) << i
					if pending == 0 {
						return true, nil
					}
				}
			}
		}
		return false, nil
	}
}

// buildRawFilterContains compiles literal substring terms once per plan.
func buildRawFilterContains(colIndex map[string]int, ex *FuncCall) func([]any) (bool, error) {
	if len(ex.Args) < 2 || !isSimpleRawExpr(ex.Args[0]) || exprHasRowAwareFuncCall(ex.Args[0]) {
		return nil
	}
	terms := make([]string, 0, len(ex.Args)-1)
	for _, arg := range ex.Args[1:] {
		lit, ok := arg.(*Literal)
		if !ok || lit.Parameter {
			return nil
		}
		s, ok := lit.Val.(string)
		if !ok {
			return nil
		}
		terms = append(terms, strings.ToLower(s))
	}
	all := ex.Name == "CONTAINS_ALL"
	textExpr := ex.Args[0]
	// Cached plans can execute concurrently. Resolve column order eagerly.
	cols := rawRowTextColumns(colIndex)
	if call, ok := textExpr.(*FuncCall); ok && call.Name == "ROW_TO_TEXT" && len(call.Args) == 0 {
		if filter := buildColumnContains(cols, terms, all); filter != nil {
			return filter
		}
	}
	plan := &simpleSelectPlan{colIndex: colIndex, rowTextCols: cols}
	return func(raw []any) (bool, error) {
		v, err := evalRawExpr(plan, raw, textExpr)
		if err != nil {
			return false, err
		}
		if v == nil {
			return false, nil
		}
		text := strings.ToLower(ftsValueToString(v))
		for _, term := range terms {
			found := strings.Contains(text, term)
			if all && !found {
				return false, nil
			}
			if !all && found {
				return true, nil
			}
		}
		return all, nil
	}
}

func buildRawFilterIn(colIndex map[string]int, ex *InExpr) func([]any) (bool, error) {
	return bindColumnIn(colIndex, ex, false)
}

func bindColumnIn(columns map[string]int, ex *InExpr, scanLocal bool) func([]any) (bool, error) {
	ref, ok := ex.Expr.(*VarRef)
	if !ok || ex.Subquery {
		return nil
	}
	column, ok := columns[strings.ToLower(ref.Name)]
	if !ok {
		return nil
	}
	for _, item := range ex.Values {
		lit, ok := item.(*Literal)
		if !ok || (lit.Parameter && !scanLocal) {
			return nil
		}
	}
	var small [8]any
	values := small[:]
	if len(ex.Values) > len(values) {
		values = make([]any, len(ex.Values))
	}
	for i, item := range ex.Values {
		values[i] = comparisonValue(item.(*Literal).Val)
	}
	test := buildInFilter(column, values[:len(ex.Values)], ex.Negate)
	if !scanLocal {
		return test
	}
	return func(raw []any) (bool, error) {
		if column < 0 || column >= len(raw) {
			return false, fmt.Errorf("column %q is out of range", ref.Name)
		}
		if _, wrapped := raw[column].(bson.Value); wrapped {
			result, err := evalRawIn(&simpleSelectPlan{colIndex: columns}, raw, ex)
			return toTri(result) == tvTrue, err
		}
		return test(raw)
	}
}

// reverseComparisonOp reverses the direction of a comparison operator,
// so that "literal op col" can be treated as "col reversed_op literal".
func reverseComparisonOp(op string) string {
	switch op {
	case "<":
		return ">"
	case "<=":
		return ">="
	case ">":
		return "<"
	case ">=":
		return "<="
	default:
		return op // "=" and "!=" / "<>" are symmetric
	}
}

// buildColLiteralFilter builds a fast comparison closure for "raw[colIdx] op litVal".
// The returned function is type-specialized for int, float64, and string to avoid
// the overhead of the generic compare() path.
func buildColLiteralFilter(colIdx int, op string, litVal any) func([]any) (bool, error) {
	switch op {
	case "=":
		if bv, ok := litVal.(bool); ok {
			return func(raw []any) (bool, error) {
				a, ok := raw[colIdx].(bool)
				return ok && a == bv, nil
			}
		}
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			if a == nil || litVal == nil {
				return false, nil
			}
			return rawEqual(a, litVal), nil
		}
	case "!=", "<>":
		if bv, ok := litVal.(bool); ok {
			return func(raw []any) (bool, error) {
				value := raw[colIdx]
				a, ok := value.(bool)
				return value != nil && (!ok || a != bv), nil
			}
		}
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			if a == nil || litVal == nil {
				return false, nil
			}
			return !rawEqual(a, litVal), nil
		}
	case "<", "<=", ">", ">=":
		// Specialize for the three common literal types to avoid compare().
		switch lv := litVal.(type) {
		case int:
			return buildIntCmpFilter(colIdx, op, lv)
		case int64:
			return buildInt64CmpFilter(colIdx, op, lv)
		case float64:
			return buildFloat64CmpFilter(colIdx, op, lv)
		case string:
			return buildStringCmpFilter(colIdx, op, lv)
		}
		// Generic fallback via compare().
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			if a == nil || litVal == nil {
				return false, nil
			}
			cmp, err := compare(a, litVal)
			if err != nil {
				return false, err
			}
			switch op {
			case "<":
				return cmp < 0, nil
			case "<=":
				return cmp <= 0, nil
			case ">":
				return cmp > 0, nil
			default: // ">="
				return cmp >= 0, nil
			}
		}
	}
	return nil
}

// buildIntCmpFilter builds a specialized ordering filter for an int literal.
func buildIntCmpFilter(colIdx int, op string, lit int) func([]any) (bool, error) {
	switch op {
	case "<":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			switch av := a.(type) {
			case int:
				return av < lit, nil
			case int64:
				return av < int64(lit), nil
			case float64:
				return av < float64(lit), nil
			}
			return false, nil
		}
	case "<=":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			switch av := a.(type) {
			case int:
				return av <= lit, nil
			case int64:
				return av <= int64(lit), nil
			case float64:
				return av <= float64(lit), nil
			}
			return false, nil
		}
	case ">":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			switch av := a.(type) {
			case int:
				return av > lit, nil
			case int64:
				return av > int64(lit), nil
			case float64:
				return av > float64(lit), nil
			}
			return false, nil
		}
	case ">=":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			switch av := a.(type) {
			case int:
				return av >= lit, nil
			case int64:
				return av >= int64(lit), nil
			case float64:
				return av >= float64(lit), nil
			}
			return false, nil
		}
	}
	return nil
}

// buildInt64CmpFilter builds a specialized ordering filter for an int64 literal.
func buildInt64CmpFilter(colIdx int, op string, lit int64) func([]any) (bool, error) {
	switch op {
	case "<":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			switch av := a.(type) {
			case int:
				return int64(av) < lit, nil
			case int64:
				return av < lit, nil
			case float64:
				return av < float64(lit), nil
			}
			return false, nil
		}
	case "<=":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			switch av := a.(type) {
			case int:
				return int64(av) <= lit, nil
			case int64:
				return av <= lit, nil
			case float64:
				return av <= float64(lit), nil
			}
			return false, nil
		}
	case ">":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			switch av := a.(type) {
			case int:
				return int64(av) > lit, nil
			case int64:
				return av > lit, nil
			case float64:
				return av > float64(lit), nil
			}
			return false, nil
		}
	case ">=":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			switch av := a.(type) {
			case int:
				return int64(av) >= lit, nil
			case int64:
				return av >= lit, nil
			case float64:
				return av >= float64(lit), nil
			}
			return false, nil
		}
	}
	return nil
}

// buildFloat64CmpFilter builds a specialized ordering filter for a float64 literal.
func buildFloat64CmpFilter(colIdx int, op string, lit float64) func([]any) (bool, error) {
	switch op {
	case "<":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			if f, ok := numericFast(a); ok {
				return f < lit, nil
			}
			return false, nil
		}
	case "<=":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			if f, ok := numericFast(a); ok {
				return f <= lit, nil
			}
			return false, nil
		}
	case ">":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			if f, ok := numericFast(a); ok {
				return f > lit, nil
			}
			return false, nil
		}
	case ">=":
		return func(raw []any) (bool, error) {
			a := raw[colIdx]
			if f, ok := numericFast(a); ok {
				return f >= lit, nil
			}
			return false, nil
		}
	}
	return nil
}

// buildStringCmpFilter builds a specialized ordering filter for a string literal.
func buildStringCmpFilter(colIdx int, op string, lit string) func([]any) (bool, error) {
	switch op {
	case "<":
		return func(raw []any) (bool, error) {
			if s, ok := comparisonValue(raw[colIdx]).(string); ok {
				return s < lit, nil
			}
			return false, nil
		}
	case "<=":
		return func(raw []any) (bool, error) {
			if s, ok := comparisonValue(raw[colIdx]).(string); ok {
				return s <= lit, nil
			}
			return false, nil
		}
	case ">":
		return func(raw []any) (bool, error) {
			if s, ok := comparisonValue(raw[colIdx]).(string); ok {
				return s > lit, nil
			}
			return false, nil
		}
	case ">=":
		return func(raw []any) (bool, error) {
			if s, ok := comparisonValue(raw[colIdx]).(string); ok {
				return s >= lit, nil
			}
			return false, nil
		}
	}
	return nil
}

// buildColColFilter builds a filter for "raw[lIdx] op raw[rIdx]" (col op col).
func buildColColFilter(lIdx int, op string, rIdx int) func([]any) (bool, error) {
	return func(raw []any) (bool, error) {
		a, b := raw[lIdx], raw[rIdx]
		if a == nil || b == nil {
			return false, nil
		}
		switch op {
		case "=":
			return rawEqual(a, b), nil
		case "!=", "<>":
			return !rawEqual(a, b), nil
		}
		cmp, err := compare(a, b)
		if err != nil {
			return false, err
		}
		switch op {
		case "<":
			return cmp < 0, nil
		case "<=":
			return cmp <= 0, nil
		case ">":
			return cmp > 0, nil
		default: // ">="
			return cmp >= 0, nil
		}
	}
}

// numericFast converts the common numeric types to float64 without the decimal
// or string-parsing branches of the general numeric() helper.
func numericFast(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case float64:
		return n, true
	}
	return 0, false
}

// buildCompiledLikeFilter compiles a SQL LIKE pattern (with default escape '\\')
// into a specialized closure. Common patterns are reduced to library calls:
//   - 'exact'       →  s == "exact"
//   - 'prefix%'     →  strings.HasPrefix(s, "prefix")
//   - '%suffix'     →  strings.HasSuffix(s, "suffix")
//   - '%middle%'    →  strings.Contains(s, "middle")
//
// Multiple '%' anchors use ordered literal searches. '_' and escaped patterns
// retain the general Unicode matcher.
func buildCompiledLikeFilter(colIdx int, pattern string, negate bool) func([]any) (bool, error) {
	return buildCompiledTextLikeFilter(colIdx, pattern, false, negate)
}

func buildCompiledILikeFilter(colIdx int, pattern string, negate bool) func([]any) (bool, error) {
	return buildCompiledTextLikeFilter(colIdx, pattern, true, negate)
}

// Share matching and SQL value conversion with the general LIKE evaluator.
func buildCompiledTextLikeFilter(colIdx int, pattern string, insensitive, negate bool) func([]any) (bool, error) {
	match := compileLikeStringMatcher(pattern, insensitive)
	return func(raw []any) (bool, error) {
		if raw[colIdx] == nil {
			return false, nil
		}
		matched := match(valueText(raw[colIdx]))
		if negate {
			matched = !matched
		}
		return matched, nil
	}
}

// buildCompiledGlobFilter compiles a GLOB / NOT GLOB pattern into a closure.
// GLOB wildcards: * matches any sequence, ? matches any single character.
func buildCompiledGlobFilter(colIdx int, pattern string, caseInsensitive, negate bool) func([]any) (bool, error) {
	if caseInsensitive {
		pattern = strings.ToLower(pattern)
	}
	matchFn := func(s string) bool {
		if caseInsensitive {
			s = strings.ToLower(s)
		}
		return matchGlobPattern(s, pattern)
	}
	if negate {
		return func(raw []any) (bool, error) {
			s, ok := raw[colIdx].(string)
			if !ok {
				return false, nil
			}
			return !matchFn(s), nil
		}
	}
	return func(raw []any) (bool, error) {
		s, ok := raw[colIdx].(string)
		if !ok {
			return false, nil
		}
		return matchFn(s), nil
	}
}

// buildInFilter builds a fast set-membership closure for col IN (litVals).
// Small lists use direct comparisons. Dense integer IDs fit in a bit mask.
func buildInFilter(colIdx int, litVals []any, negate bool) func([]any) (bool, error) {
	if len(litVals) == 1 {
		op := "="
		if negate {
			op = "!="
		}
		return buildColLiteralFilter(colIdx, op, litVals[0])
	}
	if len(litVals) >= 3 {
		if filter := buildIntegerMaskFilter(colIdx, litVals, negate); filter != nil {
			return filter
		}
	}
	if len(litVals) <= 4 {
		if filter := buildSmallInFilter(colIdx, litVals, negate); filter != nil {
			return filter
		}
	}
	hasNull := false
	// Absent domains need no set; their nil-map lookups simply do not match.
	var integers map[int64]struct{}
	var floats map[float64]struct{}
	// Floats compare to integer operands after conversion; integer-to-integer
	// comparisons must still retain all 64 bits of precision.
	var numeric map[float64]struct{}
	var texts map[string]struct{}
	var other []any
	// Bound text IDs commonly arrive in large batches. Size the set
	// once, without reserving a full set for each possible value type.
	if len(litVals) > 8 {
		n := 0
		for _, v := range litVals {
			if _, ok := v.(string); ok {
				n++
			}
		}
		if n > 0 {
			texts = make(map[string]struct{}, n)
		}
	}
	for _, v := range litVals {
		switch x := v.(type) {
		case nil:
			hasNull = true
		case int:
			if integers == nil {
				integers = make(map[int64]struct{})
			}
			if numeric == nil {
				numeric = make(map[float64]struct{})
			}
			integers[int64(x)] = struct{}{}
			numeric[float64(x)] = struct{}{}
		case int64:
			if integers == nil {
				integers = make(map[int64]struct{})
			}
			if numeric == nil {
				numeric = make(map[float64]struct{})
			}
			integers[x] = struct{}{}
			numeric[float64(x)] = struct{}{}
		case float64:
			if floats == nil {
				floats = make(map[float64]struct{})
			}
			if numeric == nil {
				numeric = make(map[float64]struct{})
			}
			floats[x] = struct{}{}
			numeric[x] = struct{}{}
		case string:
			if texts == nil {
				texts = make(map[string]struct{})
			}
			texts[x] = struct{}{}
		default:
			other = append(other, v)
		}
	}
	return func(raw []any) (bool, error) {
		a := raw[colIdx]
		if a == nil {
			return false, nil
		}
		found := false
		switch x := a.(type) {
		case int:
			_, found = integers[int64(x)]
			if !found {
				_, found = floats[float64(x)]
			}
		case int64:
			_, found = integers[x]
			if !found {
				_, found = floats[float64(x)]
			}
		case float64:
			_, found = numeric[x]
		case string:
			_, found = texts[x]
		default:
			for _, v := range other {
				if rawEqual(a, v) {
					found = true
					break
				}
			}
		}
		if found {
			return !negate, nil
		}
		return negate && !hasNull, nil
	}
}
