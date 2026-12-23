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
func compareCharLength(s string, bound int) int {
	if len(s) < bound {
		return -1
	}
	if len(s) > 0 && (len(s)-1)/utf8.UTFMax >= bound {
		return 1
	}
	return cmp.Compare(stringCharCount(s), bound)
}

func buildRawLengthFilter(columns map[string]int, call *FuncCall, other Expr, op string) func([]any) (bool, error) {
	lit, ok := other.(*Literal)
	if !ok || lit.Parameter || len(call.Args) != 1 {
		return nil
	}
	bound, ok := lit.Val.(int)
	if !ok {
		return nil
	}
	expr := call.Args[0]
	octets := call.Name == "OCTET_LENGTH"
	asText := false
	if !octets {
		// Case conversion preserves character counts but can change byte counts.
		expr, asText = lengthOperand(expr)
	}
	match := func(s string) bool {
		if octets {
			return evalCmpResult(op, cmp.Compare(len(s), bound))
		}
		return evalCmpResult(op, compareCharLength(s, bound))
	}
	if trim := bindRawTrim(columns, expr); trim != nil {
		return func(raw []any) (bool, error) {
			original, text, err := trim.evaluate(raw)
			return err == nil && original != nil && match(text), err
		}
	}
	value := compileRawValue(columns, expr)
	if value == nil {
		return nil
	}
	return func(raw []any) (bool, error) {
		v, err := value(raw)
		if err != nil || v == nil {
			return false, err
		}
		if blob, ok := v.([]byte); ok && !asText {
			return evalCmpResult(op, cmp.Compare(len(blob), bound)), nil
		}
		return match(valueText(v)), nil
	}
}
