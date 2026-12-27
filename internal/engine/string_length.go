package engine

import (
	"cmp"
	"unicode/utf8"
)

// Keep the interpreter and bound functions on the same NULL, BLOB and Unicode
// rules. Named JSON byte slices retain their text representation via valueText.
func stringLengthValue(value any) any {
	if value == nil {
		return nil
	}
	if blob, ok := value.([]byte); ok {
		return len(blob)
	}
	return stringCharCount(valueText(value))
}

func evalOctetLength(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if err := requireArgs(ex.Name, ex, 1, 1); err != nil {
		return nil, err
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	return octetLength(v), nil
}

// Text that happens to look like hex is still text. BLOB_LENGTH accepts
// hex strings and therefore has different semantics.
func octetLength(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		return len(x)
	default:
		return len(valueText(v))
	}
}

// Each decoded character occupies one to four bytes, including malformed
// bytes (one each). Divide the byte count to avoid overflowing a large bound.
func compareCharLength(s string, bound int64) int {
	if int64(len(s)) < bound {
		return -1
	}
	if len(s) > 0 && int64(len(s)-1)/utf8.UTFMax >= bound {
		return 1
	}
	return cmp.Compare(int64(stringCharCount(s)), bound)
}

func buildRawLengthFilter(columns map[string]int, call *FuncCall, other Expr, op string, binary *Binary) func([]any) (bool, error) {
	lit, ok := other.(*Literal)
	if !ok || len(call.Args) != 1 {
		return nil
	}
	bound, ok := rangeIntegerBound(lit.Val)
	if !ok && !lit.Parameter {
		return nil
	}
	match := compileLengthComparison(columns, call, op)
	if match == nil {
		return nil
	}
	if !lit.Parameter {
		return func(raw []any) (bool, error) { return match(raw, bound) }
	}

	// Rebinding can change both type and value. Preserve operand order and
	// evaluation errors for NULL and non-integer parameters.
	fallback := compileRawValue(columns, binary)
	if fallback == nil {
		return nil
	}
	return func(raw []any) (bool, error) {
		if current, ok := rangeIntegerBound(lit.Val); ok {
			return match(raw, current)
		}
		v, err := fallback(raw)
		return toTri(v) == tvTrue, err
	}
}

func compileLengthComparison(columns map[string]int, call *FuncCall, op string) func([]any, int64) (bool, error) {
	expr := call.Args[0]
	octets := call.Name == "OCTET_LENGTH"
	asText := false
	if !octets {
		// Case conversion preserves character counts but can change byte counts.
		expr, asText = lengthOperand(expr)
	}
	match := func(s string, bound int64) bool {
		if octets {
			return evalCmpResult(op, cmp.Compare(int64(len(s)), bound))
		}
		return evalCmpResult(op, compareCharLength(s, bound))
	}
	if trim := bindRawTrim(columns, expr); trim != nil {
		return func(raw []any, bound int64) (bool, error) {
			original, text, err := trim.evaluate(raw)
			return err == nil && original != nil && match(text, bound), err
		}
	}
	value := compileRawValue(columns, expr)
	if value == nil {
		return nil
	}
	return func(raw []any, bound int64) (bool, error) {
		v, err := value(raw)
		if err != nil || v == nil {
			return false, err
		}
		if blob, ok := v.([]byte); ok && !asText {
			return evalCmpResult(op, cmp.Compare(int64(len(blob)), bound)), nil
		}
		return match(valueText(v), bound), nil
	}
}
