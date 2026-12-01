// Evaluating expressions directly against a stored row, for the fast paths.
// The generic evaluator in eval_expr.go handles the same algebra over row maps.
package engine

import (
	"fmt"
	"strings"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/engine/sqlval"
)

// rawEqual performs a type-aware equality check between two interface values
// without going through the generic compare() function.  It covers the value
// types that tinySQL stores in table rows (int, int64, float64, string, bool,
// and []byte BLOBs).
// rawEqual forwards to sqlval.RawEqual; see the forwarder note on valueText
// (coerce.go) for why the implementation lives outside this package.
func rawEqual(a, b any) bool { return sqlval.RawEqual(a, b) }

func projectRawRow(plan *simpleSelectPlan, raw []any) (Row, error) {
	out := make(Row, plan.rowMapCap)
	if err := projectRawRowInto(plan, raw, out); err != nil {
		return nil, err
	}
	return out, nil
}

// projectRawRowInto overwrites every key produced by plan. A caller reusing
// out across rows must keep the same plan or clear it before projecting.
func projectRawRowInto(plan *simpleSelectPlan, raw []any, out Row) error {
	for _, p := range plan.projs {
		var v any
		if p.colIdx >= 0 {
			// Direct column reference: skip type switch, map lookup, and ToLower.
			v = raw[p.colIdx]
		} else {
			var err error
			v, err = evalRawProjection(plan, raw, p)
			if err != nil {
				return err
			}
		}
		out[p.key] = v
		if p.altKey != "" {
			out[p.altKey] = v
		}
	}
	return nil
}

// rawRowPool recycles the Row maps produced by projectRawRowPooled, used only
// by the streaming producer path (streamSimpleSelectPlan /
// streamPagedSimpleSelectPlan in stream.go), never by the materializing fast
// paths in exec_fastpath_select.go.
//
// A profile of simple single-column projections (SELECT expr FROM t) found
// this map allocation as the single largest allocation source in the whole
// query path -- around 99% of allocated objects for a scan of otherwise
// nearly-free scalar functions, dwarfing the cost of the functions
// themselves. Pooling is safe specifically here because ResultStream.Row's
// own doc comment already establishes the invariant this relies on: "Row is
// valid until the next call to Next." database/sql's driver (the only
// current caller of ReleaseRow) reads every value it needs out of a row via
// copyRow before its next call to stream.Next(), so by the time it calls
// ReleaseRow the map is not referenced anywhere else -- not by the stream
// (Next overwrites its one `current` field before producing another row),
// not by the channel (the row has already been received off it), and not by
// the driver itself (copyRow copies values out, never the map). A consumer
// that never calls ReleaseRow (a caller using ExecuteStream directly, e.g.
// cmd/server or cmd/tinysql) simply forgoes the reuse; sync.Pool.Get/Put are
// safe under concurrent use from the producer and consumer goroutines, and
// Put accepts a map regardless of which path allocated it.
var rawRowPool = sync.Pool{
	New: func() any { return make(Row) },
}

// Keep ordinary projections reusable without retaining the map buckets of a
// one-off, very wide result. Count keys before clear, including qualified keys.
const rawRowPoolMaxKeys = 256

// projectRawRowPooled is projectRawRow, but drawing its output map from
// rawRowPool instead of allocating a fresh one every row. See rawRowPool's
// doc comment for the safety argument and ReleaseRow for the release side.
func projectRawRowPooled(plan *simpleSelectPlan, raw []any) (Row, error) {
	out := rawRowPool.Get().(Row)
	if err := projectRawRowInto(plan, raw, out); err != nil {
		releasePooledRow(out)
		return nil, err
	}
	return out, nil
}

// releasePooledRow returns row to rawRowPool for reuse. Callers must not use
// row again afterward. Safe to call with a row that did not come from the
// pool (e.g. because pooling was not in effect for this stream): sync.Pool
// does not care about an object's provenance.
func releasePooledRow(row Row) {
	if resetPooledRow(row) {
		rawRowPool.Put(row)
	}
}

// resetPooledRow releases values even when the map is too wide to retain.
// Map bucket capacity is not exposed by Go; the producer's key count is the
// bound available here, rather than a precise byte limit on arbitrary maps.
func resetPooledRow(row Row) bool {
	if row == nil {
		return false
	}
	retain := len(row) <= rawRowPoolMaxKeys
	clear(row)
	return retain
}

// projectRawValues computes the projected value of every select-list item into
// vals (which must have len(plan.projs) entries), without building a Row map.
//
// It is projectRawRow split at the point the map is populated, so the DISTINCT
// fast path can hash a candidate row's output values and drop a duplicate
// before paying for the map. The two must stay in agreement about what a
// projection evaluates to; TestDistinctFastPathMatchesGeneralPath pins that
// behaviorally by comparing both paths' results.
func projectRawValues(plan *simpleSelectPlan, raw []any, vals []any) error {
	for i, p := range plan.projs {
		if p.colIdx >= 0 {
			// Direct column reference: skip type switch, map lookup, and ToLower.
			vals[i] = raw[p.colIdx]
			continue
		}
		v, err := evalRawProjection(plan, raw, p)
		if err != nil {
			return err
		}
		vals[i] = v
	}
	return nil
}

func evalRawProjection(plan *simpleSelectPlan, raw []any, p simpleProjection) (any, error) {
	if p.value != nil {
		return p.value(raw)
	}
	return evalRawExpr(plan, raw, p.expr)
}

// rowFromProjectedValues materializes the Row map for already-computed
// projection values, populating the same primary and alternate keys
// projectRawRow does.
func rowFromProjectedValues(plan *simpleSelectPlan, vals []any) Row {
	out := make(Row, plan.rowMapCap)
	for i, p := range plan.projs {
		out[p.key] = vals[i]
		if p.altKey != "" {
			out[p.altKey] = vals[i]
		}
	}
	return out
}

// appendDistinctKey appends the DISTINCT dedup key for one row's projected
// values, byte-for-byte identical to the key distinctRows (row_helpers.go)
// builds from the materialized Row map.
//
// That identity is what makes the fast path safe, and it holds because output
// column i is projection i: distinctRows looks up r[lower(outputCols[i])], and
// projectRawRow writes projection i's value at exactly that key. The one shape
// where the correspondence breaks — two projections sharing an output name, so
// the map holds only the last one's value under that key — is rejected up front
// by distinctProjectionsSafe.
func appendDistinctKey(buf []byte, vals []any) []byte {
	for i, v := range vals {
		if i > 0 {
			buf = append(buf, '|')
		}
		buf = writeFmtKeyPart(buf, v)
	}
	return buf
}

// distinctProjectionsSafe reports whether every projection writes a distinct
// Row map key, which is the precondition appendDistinctKey relies on.
//
// `SELECT DISTINCT a AS x, b AS x` collapses to a single "x" entry in the Row
// map, so the general path's key repeats b's value twice while a
// values-based key would use a's value and then b's — a real divergence, not a
// hypothetical one. Such a query falls back to the general path.
func distinctProjectionsSafe(projs []simpleProjection) bool {
	if len(projs) < 2 {
		return true
	}
	seen := make(map[string]struct{}, len(projs))
	for _, p := range projs {
		if _, dup := seen[p.key]; dup {
			return false
		}
		seen[p.key] = struct{}{}
	}
	return true
}

func evalRawExpr(plan *simpleSelectPlan, raw []any, e Expr) (any, error) {
	switch ex := e.(type) {
	case *Literal:
		return ex.Val, nil
	case *VarRef:
		key := ex.Lower
		if key == "" {
			key = strings.ToLower(ex.Name)
		}
		i, ok := plan.colIndex[key]
		if !ok {
			return nil, unknownColumnErr(ex.Name, columnSuggestion(ex.Name, plan.colIndex))
		}
		if i < 0 || i >= len(raw) {
			return nil, fmt.Errorf("column %q is out of range", ex.Name)
		}
		return raw[i], nil
	case *IsNull:
		v, err := evalRawExpr(plan, raw, ex.Expr)
		if err != nil {
			return nil, err
		}
		is := isNull(v)
		if ex.Negate {
			return !is, nil
		}
		return is, nil
	case *Unary:
		return evalRawUnary(plan, raw, ex)
	case *Binary:
		return evalRawBinary(plan, raw, ex)
	case *LikeExpr:
		return evalRawLike(plan, raw, ex)
	case *InExpr:
		return evalRawIn(plan, raw, ex)
	case *RegexpExpr:
		return evalRawRegexp(plan, raw, ex)
	case *BetweenExpr:
		return evalRawBetween(plan, raw, ex)
	case *FuncCall:
		return evalRawFuncCall(plan, raw, ex)
	case *CaseExpr:
		return evalRawCase(plan, raw, ex)
	default:
		return nil, fmt.Errorf("unsupported fast-path expression %T", e)
	}
}

// evalRawCase evaluates the operand once and only the first matching branch.
// Keep the generic evaluator's comparison, NULL and error behavior intact.
func evalRawCase(plan *simpleSelectPlan, raw []any, ex *CaseExpr) (any, error) {
	var target any
	if ex.Operand != nil {
		var err error
		target, err = evalRawExpr(plan, raw, ex.Operand)
		if err != nil {
			return nil, err
		}
	}
	for _, branch := range ex.Whens {
		value, err := evalRawExpr(plan, raw, branch.When)
		if err != nil {
			return nil, err
		}
		matched := false
		if ex.Operand != nil {
			matched = caseValuesEqual(target, value)
		} else {
			matched = toTri(value) == tvTrue
		}
		if matched {
			return evalRawExpr(plan, raw, branch.Then)
		}
	}
	if ex.Else != nil {
		return evalRawExpr(plan, raw, ex.Else)
	}
	return nil, nil
}

// evalRawBetween evaluates BETWEEN in the raw fast path with a single
// evaluation of the comparand.
func evalRawBetween(plan *simpleSelectPlan, raw []any, ex *BetweenExpr) (any, error) {
	v, err := evalRawExpr(plan, raw, ex.Expr)
	if err != nil {
		return nil, err
	}
	lo, err := evalRawExpr(plan, raw, ex.Lo)
	if err != nil {
		return nil, err
	}
	hi, err := evalRawExpr(plan, raw, ex.Hi)
	if err != nil {
		return nil, err
	}
	return betweenResult(v, lo, hi, ex.Negate)
}

// rawCallScratch holds the reusable argument wrappers for one
// evalRawFuncCall invocation. The raw fast path evaluates function calls
// once per row; allocating the args slice, one Literal per argument, the
// FuncCall copy (which escapes through the map-dispatched handler) and an
// empty Row map on every row made the allocator — not the function body —
// the dominant cost of expression-heavy scans (e.g. per-row
// VEC_COSINE_SIMILARITY in RAG queries). ROW_TO_TEXT is handled separately
// because it intentionally reads every ambient row value. Other handlers
// only read the wrappers to extract argument values and never retain them,
// so recycling the backing structs through a pool is safe; nested calls
// simply draw their own scratch instance.
type rawCallScratch struct {
	call FuncCall
	args []Expr
	lits []Literal
}

// Release references even on argument/handler errors. Oversized one-off calls
// must not leave large wrapper buffers or document values in the pool.
func (sc *rawCallScratch) reset() {
	sc.call = FuncCall{}
	clear(sc.args)
	clear(sc.lits)
	if cap(sc.args) > 256 {
		sc.args = nil
		sc.lits = nil
	}
}

var rawCallScratchPool = sync.Pool{
	New: func() any { return new(rawCallScratch) },
}

// rawEmptyRow is the shared no-columns row passed to handlers on the raw
// fast path. All arguments arrive pre-evaluated as literals, so handlers
// never look anything up in it (ROW_TO_TEXT, which reads the ambient row,
// is excluded from this path by isSimpleRawExpr).
var rawEmptyRow = Row{}

func evalRawFuncCall(plan *simpleSelectPlan, raw []any, ex *FuncCall) (any, error) {
	if ex.Over != nil {
		return nil, fmt.Errorf("window function %s is not supported in raw expression evaluation", ex.Name)
	}
	if ex.Name == "ROW_TO_TEXT" {
		return evalRawRowToText(plan, raw, ex)
	}
	// Conditional/NULL functions consume expressions lazily. Sending them
	// through the argument-wrapper pool below evaluates discarded branches
	// and can raise errors that their ordinary handlers would never reach.
	switch ex.Name {
	case "CAST":
		return evalCastArgs(ex.Args, func(arg Expr) (any, error) {
			return evalRawExpr(plan, raw, arg)
		})
	case "YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND", "DAYOFWEEK", "DAYOFYEAR", "WEEKOFYEAR", "QUARTER", "ISODOW":
		return evalDateComponent(ex.Name, ex.Args, func(arg Expr) (any, error) {
			return evalRawExpr(plan, raw, arg)
		})
	case "TO_CALENDAR", "FROM_CALENDAR", "CALENDAR_CONVERT":
		return evalCalendarConversionCall(ex, func(arg Expr) (any, error) {
			return evalRawExpr(plan, raw, arg)
		})
	case "CONVERT", "TRY_CONVERT":
		return evalConvertCall(ex, func(arg Expr) (any, error) {
			return evalRawExpr(plan, raw, arg)
		})
	case "DATEDIFF", "TIMESTAMPDIFF":
		return evalDateDiffCall(ex, func(arg Expr) (any, error) {
			return evalRawExpr(plan, raw, arg)
		})
	case "DATEPART":
		return evalDatePartCall(ex, func(arg Expr) (any, error) {
			return evalRawExpr(plan, raw, arg)
		})
	case "MAKE_DATE", "DATEFROMPARTS", "LAST_DAY", "DAYNAME", "MONTHNAME":
		return evalCalendarCall(ex, func(arg Expr) (any, error) {
			return evalRawExpr(plan, raw, arg)
		})
	case "BLOB_LENGTH", "BLOB_HEX", "BLOB_FROM_HEX", "BLOB_SUBSTR", "BLOB_CONCAT", "BLOB_TO_BASE64", "BLOB_FROM_BASE64", "BLOB_EQUAL":
		return evalRawBlobFuncCall(plan, raw, ex)
	case "NOW", "GETDATE", "TODAY", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP":
		if err := requireNoArgs(ex); err != nil {
			return nil, err
		}
		if handler := boundFuncHandler(ex); handler != nil {
			return handler(ExecEnv{now: plan.now}, ex, rawEmptyRow)
		}
		return evalFuncCall(ExecEnv{now: plan.now}, ex, rawEmptyRow)
	case "DATE":
		if len(ex.Args) == 1 {
			value, err := evalRawExpr(plan, raw, ex.Args[0])
			if err != nil {
				return nil, err
			}
			return dateTextValue(ExecEnv{now: plan.now}, value)
		}
		if len(ex.Args) > 1 {
			return nil, rejectDateModifiers("DATE", ex.Args, 1)
		}
	case "TIME", "DATETIME", "JULIANDAY", "UNIXEPOCH", "STRFTIME",
		"DATE_ADD", "DATE_SUB", "DATEADD", "DATESUB", "OVERLAPS", "EXTRACT", "DATE_TRUNC", "EOMONTH", "ADD_MONTHS":
		if rawDateCallNeedsOrder(ex) {
			return evalRawDateFuncCall(plan, raw, ex)
		}
	case "TRIM", "LTRIM", "RTRIM":
		if len(ex.Args) < 1 || len(ex.Args) > 2 {
			return nil, fmt.Errorf("%s expects 1 or 2 arguments", ex.Name)
		}
		value, err := evalRawExpr(plan, raw, ex.Args[0])
		if err != nil {
			return nil, err
		}
		if value == nil {
			return nil, nil
		}
		str := valueText(value)
		cutset := ""
		if len(ex.Args) == 2 {
			cut, err := evalRawExpr(plan, raw, ex.Args[1])
			if err != nil {
				return nil, err
			}
			if cut == nil {
				return nil, nil
			}
			var ok bool
			cutset, ok = cut.(string)
			if !ok {
				return nil, fmt.Errorf("%s cutset must be a string", ex.Name)
			}
			if cutset == "" {
				return str, nil
			}
		}
		side := trimBoth
		if ex.Name == "LTRIM" {
			side = trimLeft
		} else if ex.Name == "RTRIM" {
			side = trimRight
		}
		return trimStringValue(value, str, cutset, side)
	case "JSON_GET", "JSON_EXTRACT":
		if len(ex.Args) != 2 {
			return nil, fmt.Errorf("%s expects (json, path)", ex.Name)
		}
		doc, err := evalRawExpr(plan, raw, ex.Args[0])
		if err != nil {
			return nil, err
		}
		value, err := evalRawExpr(plan, raw, ex.Args[1])
		if err != nil {
			return nil, err
		}
		path, _ := value.(string)
		return jsonGet(doc, path), nil
	case "CONCAT_WS", "COLUMNS_TO_TEXT":
		if len(ex.Args) < 2 {
			return nil, fmt.Errorf("CONCAT_WS expects at least 2 arguments")
		}
		sep, err := evalRawExpr(plan, raw, ex.Args[0])
		if err != nil {
			return nil, err
		}
		if sep == nil {
			return nil, nil
		}
		return joinTextValues(valueText(sep), len(ex.Args)-1, func(i int) (any, error) { return evalRawExpr(plan, raw, ex.Args[i+1]) })
	case "COALESCE", "IFNULL", "NVL":
		for _, arg := range ex.Args {
			v, err := evalRawExpr(plan, raw, arg)
			if err != nil {
				return nil, err
			}
			if v != nil {
				return v, nil
			}
		}
		return nil, nil
	case "ISNULL":
		if len(ex.Args) != 1 {
			return nil, fmt.Errorf("ISNULL expects 1 argument")
		}
		v, err := evalRawExpr(plan, raw, ex.Args[0])
		if err != nil {
			return nil, err
		}
		return v == nil, nil
	case "NULLIF":
		if len(ex.Args) != 2 {
			return nil, fmt.Errorf("NULLIF expects 2 args")
		}
		left, err := evalRawExpr(plan, raw, ex.Args[0])
		if err != nil {
			return nil, err
		}
		// Preserve NULLIF's existing left-to-right evaluation of both operands.
		right, err := evalRawExpr(plan, raw, ex.Args[1])
		if err != nil {
			return nil, err
		}
		return nullifValues(left, right)
	case "IF", "IIF":
		if len(ex.Args) != 3 {
			return nil, fmt.Errorf("IF expects 3 arguments: (condition, true_value, false_value)")
		}
		cond, err := evalRawExpr(plan, raw, ex.Args[0])
		if err != nil {
			return nil, err
		}
		branch := 2
		if ifConditionTrue(cond) {
			branch = 1
		}
		return evalRawExpr(plan, raw, ex.Args[branch])
	}
	if v, ok, err := evalRawVectorFunc(plan, raw, ex); ok {
		return v, err
	}
	if len(ex.Args) == 1 && (ex.Name == "UPPER" || ex.Name == "LOWER") {
		val, err := evalRawExpr(plan, raw, ex.Args[0])
		if err != nil {
			return nil, err
		}
		return caseStringValue(val, ex.Name == "UPPER"), nil
	}
	sc := rawCallScratchPool.Get().(*rawCallScratch)
	defer func() { sc.reset(); rawCallScratchPool.Put(sc) }()
	if cap(sc.args) < len(ex.Args) {
		sc.args = make([]Expr, len(ex.Args))
		sc.lits = make([]Literal, len(ex.Args))
	}
	args := sc.args[:len(ex.Args)]
	lits := sc.lits[:len(ex.Args)]
	for i, arg := range ex.Args {
		if lit, ok := arg.(*Literal); ok {
			args[i] = lit
			continue
		}
		v, err := evalRawExpr(plan, raw, arg)
		if err != nil {
			return nil, err
		}
		lits[i].Val = v
		args[i] = &lits[i]
	}
	sc.call = FuncCall{Name: ex.Name, Args: args, Star: ex.Star, Distinct: ex.Distinct}
	if h := boundFuncHandler(ex); h != nil {
		// Handler resolved at parse time; call it directly instead of going
		// back through evalFuncCall's registry dispatch. ex.Over was already
		// rejected above, so this cannot bypass the window-function check.
		return h(ExecEnv{now: plan.now}, &sc.call, rawEmptyRow)
	}
	return evalFuncCall(ExecEnv{now: plan.now}, &sc.call, rawEmptyRow)
}

// evalRawRowToText is the raw-row equivalent of evalRowToTextFunc. The
// public function orders unqualified Row-map keys alphabetically, so the
// plan caches the corresponding raw indexes in that same order. This keeps
// whole-row LIKE searches correct without allocating the qualified and
// unqualified map entries that rowsFromTable normally needs.
func evalRawRowToText(plan *simpleSelectPlan, raw []any, ex *FuncCall) (any, error) {
	if len(ex.Args) > 0 {
		return nil, fmt.Errorf("ROW_TO_TEXT expects no arguments")
	}
	return rawRowToText(plan.rowTextColumns(), raw), nil
}

// rawRowToText concatenates the given raw column positions (already in
// ROW_TO_TEXT's sorted-unqualified-name order) into one space-separated
// string. Factored out of evalRawRowToText so buildRawRowToTextAndFilter can
// build the same string once per row and reuse it across every ROW_TO_TEXT()
// LIKE term in an AND chain, instead of each term rebuilding it independently.
func rawRowToText(cols []int, raw []any) string {
	var sb strings.Builder
	for _, col := range cols {
		if col < 0 || col >= len(raw) || raw[col] == nil {
			continue
		}
		if sb.Len() > 0 {
			sb.WriteByte(' ')
		}
		ftsWriteValue(&sb, raw[col])
	}
	return sb.String()
}

func evalRawUnary(plan *simpleSelectPlan, raw []any, ex *Unary) (any, error) {
	if ex.folded != nil && !unaryOperandIsParameter(ex) {
		return ex.folded, nil
	}
	v, err := evalRawExpr(plan, raw, ex.Expr)
	if err != nil {
		return nil, err
	}
	return applyUnaryOp(ex.Op, v)
}

// applyUnaryOp applies a unary +/-/NOT operator to an already-evaluated
// operand. Factored out of evalRawUnary so evalJoinRawUnary
// (exec_fastpath_join.go) can reach the same switch directly instead of
// wrapping its operand in a synthetic &simpleSelectPlan{}/&Unary{}/&Literal{}
// trio purely to call evalRawUnary — three heap allocations per row, on a
// join fast path whose whole purpose is avoiding per-row allocation.
func applyUnaryOp(op string, v any) (any, error) {
	switch op {
	case "+":
		if n, ok := unaryNumeric("+", v); ok {
			return n, nil
		}
		if v == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("unary + non-numeric")
	case "-":
		if n, ok := unaryNumeric("-", v); ok {
			return n, nil
		}
		if v == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("unary - non-numeric")
	case "NOT":
		return triToValue(triNot(toTri(v))), nil
	default:
		return nil, fmt.Errorf("unknown unary operator: %s", op)
	}
}

func evalRawBinary(plan *simpleSelectPlan, raw []any, ex *Binary) (any, error) {
	if ex.Op == "AND" || ex.Op == "OR" {
		lv, err := evalRawExpr(plan, raw, ex.Left)
		if err != nil {
			return nil, err
		}
		if ex.Op == "AND" && toTri(lv) == tvFalse {
			return false, nil
		}
		if ex.Op == "OR" && toTri(lv) == tvTrue {
			return true, nil
		}
		rv, err := evalRawExpr(plan, raw, ex.Right)
		if err != nil {
			return nil, err
		}
		if ex.Op == "AND" {
			return triToValue(triAnd(toTri(lv), toTri(rv))), nil
		}
		return triToValue(triOr(toTri(lv), toTri(rv))), nil
	}

	lv, err := evalRawExpr(plan, raw, ex.Left)
	if err != nil {
		return nil, err
	}
	rv, err := evalRawExpr(plan, raw, ex.Right)
	if err != nil {
		return nil, err
	}
	if isArithmeticOp(ex.Op) {
		return evalArithmeticBinary(ex.Op, lv, rv)
	}
	if isComparisonOp(ex.Op) {
		return evalComparisonBinary(ex.Op, lv, rv)
	}
	return nil, fmt.Errorf("unknown binary operator: %s", ex.Op)
}

// evalRawLike evaluates a LIKE / NOT LIKE expression in the fast raw path.
// Both the subject and the pattern must be simple raw-path expressions.
func evalRawLike(plan *simpleSelectPlan, raw []any, ex *LikeExpr) (any, error) {
	val, err := evalRawExpr(plan, raw, ex.Expr)
	if err != nil {
		return nil, err
	}
	patVal, err := evalRawExpr(plan, raw, ex.Pattern)
	if err != nil {
		return nil, err
	}
	if val == nil || patVal == nil {
		// SQL three-valued logic: a NULL operand makes the predicate
		// unknown, not false — returning false here would be silently
		// wrong once this result is negated by an enclosing NOT (see
		// evalRawUnary's NOT case, which relies on toTri/triNot).
		return nil, nil
	}
	str := valueText(val)
	pattern := valueText(patVal)
	var matched bool
	if ex.GlobStyle {
		if ex.CaseInsensitive {
			matched = matchGlobPattern(strings.ToLower(str), strings.ToLower(pattern))
		} else {
			matched = matchGlobPattern(str, pattern)
		}
	} else {
		escapeChar := '\\'
		if ex.Escape != nil {
			escVal, err := evalRawExpr(plan, raw, ex.Escape)
			if err != nil {
				return nil, err
			}
			if escStr, ok := escVal.(string); ok && len(escStr) == 1 {
				escapeChar = rune(escStr[0])
			}
		}
		if ex.Escape == nil {
			matched = compileCachedLikeMatcher(pattern, ex.CaseInsensitive)(str)
		} else if ex.CaseInsensitive {
			matched = matchLikePattern(strings.ToLower(str), strings.ToLower(pattern), escapeChar)
		} else {
			matched = matchLikePattern(str, pattern, escapeChar)
		}
	}
	if ex.Negate {
		return !matched, nil
	}
	return matched, nil
}

// evalRawRegexp evaluates REGEXP / RLIKE / SIMILAR TO in the raw fast path.
func evalRawRegexp(plan *simpleSelectPlan, raw []any, ex *RegexpExpr) (any, error) {
	val, err := evalRawExpr(plan, raw, ex.Expr)
	if err != nil {
		return nil, err
	}
	patVal, err := evalRawExpr(plan, raw, ex.Pattern)
	if err != nil {
		return nil, err
	}
	if val == nil || patVal == nil {
		// See the matching comment in evalRawLike: NULL makes this unknown,
		// not false, so an enclosing NOT stays excluded rather than flipping.
		return nil, nil
	}
	str := valueText(val)
	pattern := valueText(patVal)
	if ex.SimilarTo {
		pattern = similarToRegexp(pattern)
	}
	match, err := compileCachedRegexpMatcher(pattern)
	if err != nil {
		return nil, fmt.Errorf("REGEXP: invalid pattern %q: %v", pattern, err)
	}
	matched := match(str)
	if ex.Negate {
		return !matched, nil
	}
	return matched, nil
}

// evalRawIn evaluates an IN / NOT IN expression in the raw fast path.
func evalRawIn(plan *simpleSelectPlan, raw []any, ex *InExpr) (any, error) {
	val, err := evalRawExpr(plan, raw, ex.Expr)
	if err != nil {
		return nil, err
	}
	if val == nil {
		// SQL three-valued logic: NULL IN (...) and NULL NOT IN (...) are
		// both unknown, not a definite true/false — critically, this must
		// be decided before rawEqual, whose nil-vs-nil branch returns true
		// (a Go-equality convention used elsewhere for grouping/dedup, not
		// SQL equality, where NULL never equals NULL).
		return nil, nil
	}
	hasNull := false
	for _, valExpr := range ex.Values {
		listVal, err := evalRawExpr(plan, raw, valExpr)
		if err != nil {
			return nil, err
		}
		if listVal == nil {
			hasNull = true
			continue
		}
		if rawEqual(val, listVal) {
			if ex.Negate {
				return false, nil
			}
			return true, nil
		}
	}
	if hasNull {
		return nil, nil
	}
	if ex.Negate {
		return true, nil
	}
	return false, nil
}
