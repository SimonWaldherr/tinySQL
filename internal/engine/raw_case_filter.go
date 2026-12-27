package engine

import (
	"strings"
	"unicode/utf8"
)

// Compare text directly with a literal before boxing or copying a result
// for projection. Stay in the expression tier to preserve AND/OR error order.
func buildRawTextLiteralFilter(columns map[string]int, expr Expr) func([]any) (bool, error) {
	binary, ok := expr.(*Binary)
	if !ok || !isComparisonOp(binary.Op) {
		return nil
	}
	op := binary.Op
	call, ok := binary.Left.(*FuncCall)
	other := binary.Right
	if !ok {
		call, ok = binary.Right.(*FuncCall)
		other = binary.Left
		op = reverseComparisonOp(op)
	}
	if !ok || call.Over != nil || call.Filter != nil {
		return nil
	}
	switch call.Name {
	case "LENGTH", "LEN", "CHAR_LENGTH", "OCTET_LENGTH":
		return buildRawLengthFilter(columns, call, other, op, binary)
	}
	if op != "=" && op != "!=" && op != "<>" {
		return nil
	}
	want, ok := rawStringLiteral(other)
	if !ok {
		return nil
	}
	match := bindTextMatch(call, want)
	if match == nil {
		return nil
	}
	negate := op != "="
	if trim := bindRawTrim(columns, call.Args[0]); trim != nil {
		return func(raw []any) (bool, error) {
			original, text, err := trim.evaluate(raw)
			if err != nil || original == nil {
				return false, err
			}
			return match(text) != negate, nil
		}
	}
	value := compileRawValue(columns, call.Args[0])
	if value == nil {
		return nil
	}
	return func(raw []any) (bool, error) {
		v, err := value(raw)
		if err != nil || v == nil {
			return false, err
		}
		return match(valueText(v)) != negate, nil
	}
}

func bindTextMatch(call *FuncCall, want string) func(string) bool {
	switch call.Name {
	case "LOWER", "UPPER":
		if len(call.Args) == 1 {
			upper := call.Name == "UPPER"
			return func(s string) bool { return equalConvertedCase(s, want, upper) }
		}
	case "LEFT", "RIGHT":
		width, _, ok := rawSliceBounds(call)
		if ok {
			right := call.Name == "RIGHT"
			return func(s string) bool { return stringEdgeView(s, width, right) == want }
		}
	case "SUBSTR", "SUBSTRING":
		start, length, ok := rawSliceBounds(call)
		if ok {
			limited := len(call.Args) == 3
			return func(s string) bool { return substringView(s, start, length, limited) == want }
		}
	case "SPLIT_PART":
		if len(call.Args) != 3 {
			return nil
		}
		delim, ok := rawStringLiteral(call.Args[1])
		part, fixed := call.Args[2].(*Literal)
		if !ok || !fixed || part.Parameter {
			return nil
		}
		if n, ok := part.Val.(int); ok {
			return func(s string) bool { return splitPartAt(s, delim, n-1) == want }
		}
	}
	return nil
}

func equalConvertedCase(text, want string, upper bool) bool {
	from, to := byte('A'), byte('a')
	if upper {
		from, to = to, from
	}
	for i := 0; i < min(len(text), len(want)); i++ {
		c := text[i]
		if c >= utf8.RuneSelf || want[i] >= utf8.RuneSelf {
			// Conversion can change byte widths and replace invalid UTF-8.
			// Keep the SQL scalar's exact Unicode behavior for the suffix.
			if upper {
				return strings.ToUpper(text[i:]) == want[i:]
			}
			return strings.ToLower(text[i:]) == want[i:]
		}
		if c-from < 26 {
			c = c - from + to
		}
		if c != want[i] {
			return false
		}
	}
	return len(text) == len(want)
}
