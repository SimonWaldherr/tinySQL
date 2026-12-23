package engine

import (
	"fmt"
	"net/url"
)

// Prepare only functions with row-independent semantics. Unsupported children,
// invalid arities and statement clocks retain the complete interpreter call.
func compileRawScalar(columns map[string]int, call *FuncCall) rawValueEvaluator {
	if call == nil || call.Over != nil || call.Filter != nil {
		return nil
	}
	switch call.Name {
	case "URL_RESOLVE":
		if len(call.Args) != 2 {
			return nil
		}
		text, ok := rawStringLiteral(call.Args[0])
		if !ok {
			return nil
		}
		base, err := url.Parse(text)
		if err != nil {
			return nil
		}
		ref := compileRawValue(columns, call.Args[1])
		if ref == nil {
			return nil
		}
		return func(raw []any) (any, error) {
			v, err := ref(raw)
			if err != nil || v == nil {
				return nil, err
			}
			return resolveURLReference(base, v)
		}
	case "LOWER", "UPPER":
		return compileRawCaseConversion(columns, call)
	case "LEFT", "RIGHT", "SUBSTR", "SUBSTRING":
		return compileRawStringSlice(columns, call)
	case "LPAD", "RPAD":
		return compileRawPad(columns, call)
	case "REGEXP_MATCH", "REGEXP_EXTRACT", "REGEXP_REPLACE":
		return compileRawRegexp(columns, call)
	case "LENGTH", "LEN", "CHAR_LENGTH":
		if len(call.Args) != 1 {
			return nil
		}
		return compileRawLength(columns, call.Args[0])
	case "ISNULL", "OCTET_LENGTH":
		if len(call.Args) != 1 {
			return nil
		}
		value := compileRawValue(columns, call.Args[0])
		if value == nil {
			return nil
		}
		bytes := call.Name == "OCTET_LENGTH"
		return func(raw []any) (any, error) {
			v, err := value(raw)
			if err != nil {
				return nil, err
			}
			if bytes {
				return octetLength(v), nil
			}
			return isNull(v), nil
		}
	case "INSTR", "POSITION", "LOCATE", "CONTAINS", "STARTS_WITH", "ENDS_WITH":
		if len(call.Args) != 2 {
			return nil
		}
		left, right := compileRawValue(columns, call.Args[0]), compileRawValue(columns, call.Args[1])
		if left == nil || right == nil {
			return nil
		}
		name := call.Name
		return func(raw []any) (any, error) {
			a, err := left(raw)
			if err != nil {
				return nil, err
			}
			// Keep argument evaluation in SQL order, even for LOCATE.
			b, err := right(raw)
			if err != nil {
				return nil, err
			}
			switch name {
			case "CONTAINS", "STARTS_WITH", "ENDS_WITH":
				return textPredicate(name, a, b), nil
			case "LOCATE", "POSITION":
				a, b = b, a
			}
			if a == nil || b == nil {
				return nil, nil
			}
			return instrPosition(valueText(a), valueText(b)), nil
		}
	case "SPLIT_PART", "REPLACE":
		return compileRawTextTransform(columns, call)
	case "NULLIF":
		if len(call.Args) != 2 {
			return nil
		}
		left, right := compileRawValue(columns, call.Args[0]), compileRawValue(columns, call.Args[1])
		if left == nil || right == nil {
			return nil
		}
		return func(raw []any) (any, error) {
			a, err := left(raw)
			if err != nil {
				return nil, err
			}
			// The right operand still runs when the left value is NULL.
			b, err := right(raw)
			if err != nil {
				return nil, err
			}
			return nullifValues(a, b)
		}
	case "IF", "IIF":
		if len(call.Args) != 3 {
			return nil
		}
		condition := compileRawValue(columns, call.Args[0])
		yes, no := compileRawValue(columns, call.Args[1]), compileRawValue(columns, call.Args[2])
		if condition == nil || yes == nil || no == nil {
			return nil
		}
		return func(raw []any) (any, error) {
			value, err := condition(raw)
			if err != nil {
				return nil, err
			}
			if ifConditionTrue(value) {
				return yes(raw)
			}
			return no(raw)
		}
	case "TRIM", "LTRIM", "RTRIM":
		return compileRawTrim(columns, call)
	case "GEO_LON", "GEO_X", "ST_X", "GEO_LAT", "GEO_Y", "ST_Y",
		"GEO_DISTANCE", "ST_DISTANCE", "HAVERSINE", "GEO_DWITHIN", "ST_DWITHIN",
		"GEO_BEARING", "ST_AZIMUTH", "GEO_WITHIN_BBOX", "ST_WITHIN_BBOX":
		return compilePointScalar(columns, call)
	case "JSON_SET":
		if len(call.Args) != 3 {
			return nil
		}
		path, ok := rawStringLiteral(call.Args[1])
		if !ok {
			return nil
		}
		doc, value := compileRawValue(columns, call.Args[0]), compileRawValue(columns, call.Args[2])
		if doc == nil || value == nil {
			return nil
		}
		parts := cachedJSONPath(path)
		return func(raw []any) (any, error) {
			d, err := doc(raw)
			if err != nil {
				return nil, err
			}
			v, err := value(raw)
			if err != nil {
				return nil, err
			}
			return setJSONParts(d, parts, v, true), nil
		}
	case "JSON_GET", "JSON_EXTRACT":
		if len(call.Args) != 2 {
			return nil
		}
		doc := compileRawValue(columns, call.Args[0])
		if doc == nil {
			return nil
		}
		if literal, ok := call.Args[1].(*Literal); ok {
			if literal.Parameter {
				return nil
			}
			path, ok := literal.Val.(string)
			if !ok || path == "" {
				return nil
			}
			parts := cachedJSONPath(path)
			return func(raw []any) (any, error) {
				value, err := doc(raw)
				if err != nil {
					return nil, err
				}
				return jsonGetByParts(value, parts), nil
			}
		}
		path := compileRawValue(columns, call.Args[1])
		if path == nil {
			return nil
		}
		return func(raw []any) (any, error) {
			value, err := doc(raw)
			if err != nil {
				return nil, err
			}
			key, err := path(raw)
			if err != nil {
				return nil, err
			}
			text, _ := key.(string)
			return jsonGet(value, text), nil
		}
	}
	if date := compileRawDateComponent(columns, call); date != nil {
		return func(raw []any) (any, error) {
			value, err := date(raw)
			if err != nil {
				return nil, err
			}
			return value.toAny(), nil
		}
	}
	return nil
}

// Fixed widths and fill strings are common in formatted IDs and reports.
// Leave dynamic arguments to the evaluator so parameters stay live.
func compileRawPad(columns map[string]int, call *FuncCall) rawValueEvaluator {
	if len(call.Args) != 2 && len(call.Args) != 3 {
		return nil
	}
	width, ok := rawStringPosition(call.Args[1])
	if !ok || width < 0 {
		return nil
	}
	fill := " "
	if len(call.Args) == 3 {
		fill, ok = rawStringLiteral(call.Args[2])
		if !ok {
			return nil
		}
	}
	value := compileRawValue(columns, call.Args[0])
	if value == nil {
		return nil
	}
	name := call.Name
	return func(raw []any) (any, error) {
		v, err := value(raw)
		if err != nil || v == nil {
			return nil, err
		}
		return padValue(name, v, valueText(v), fill, width)
	}
}

func compileRawTextTransform(columns map[string]int, call *FuncCall) rawValueEvaluator {
	if len(call.Args) != 3 {
		return nil
	}
	text := compileRawValue(columns, call.Args[0])
	pattern := compileRawValue(columns, call.Args[1])
	arg := compileRawValue(columns, call.Args[2])
	if text == nil || pattern == nil || arg == nil {
		return nil
	}
	split := call.Name == "SPLIT_PART"
	return func(raw []any) (any, error) {
		v, err := text(raw)
		if err != nil {
			return nil, err
		}
		p, err := pattern(raw)
		if err != nil {
			return nil, err
		}
		a, err := arg(raw)
		if err != nil || v == nil || p == nil || a == nil {
			return nil, err
		}
		if split {
			return splitPartValue(v, p, a)
		}
		return replaceText(v, valueText(v), valueText(p), valueText(a)), nil
	}
}

func compileRawCaseConversion(columns map[string]int, call *FuncCall) rawValueEvaluator {
	if len(call.Args) != 1 {
		return nil
	}
	upper := call.Name == "UPPER"
	if trim := bindRawTrim(columns, call.Args[0]); trim != nil {
		return func(raw []any) (any, error) {
			original, text, err := trim.evaluate(raw)
			if err != nil || original == nil {
				return nil, err
			}
			return caseStringText(original, text, upper), nil
		}
	}
	if nested, ok := call.Args[0].(*FuncCall); ok && len(nested.Args) == 1 &&
		nested.Over == nil && nested.Filter == nil && (nested.Name == "UPPER" || nested.Name == "LOWER") {
		if value := compileRawValue(columns, nested.Args[0]); value != nil {
			nestedUpper := nested.Name == "UPPER"
			return func(raw []any) (any, error) {
				v, err := value(raw)
				if err != nil || v == nil {
					return nil, err
				}
				if text, ok := v.(string); ok && stringIsASCII(text) {
					return caseStringValue(v, upper), nil
				}
				// Unicode's upper and lower mappings are not inverses. Keep
				// both mappings and pass the intermediate as a plain string.
				return mapStringCase(mapStringCase(valueText(v), nestedUpper), upper), nil
			}
		}
	}
	value := compileRawValue(columns, call.Args[0])
	if value == nil {
		return nil
	}
	return func(raw []any) (any, error) {
		v, err := value(raw)
		if err != nil {
			return nil, err
		}
		return caseStringValue(v, upper), nil
	}
}

// Literal positions cannot fail during evaluation. Bound parameters and
// dynamic positions keep the existing evaluator and argument ordering.
func compileRawStringSlice(columns map[string]int, call *FuncCall) rawValueEvaluator {
	position, length, ok := rawSliceBounds(call)
	if !ok {
		return nil
	}
	substring := call.Name == "SUBSTR" || call.Name == "SUBSTRING"
	limited := len(call.Args) == 3
	value := compileRawValue(columns, call.Args[0])
	if value == nil {
		return nil
	}
	right := call.Name == "RIGHT"
	return func(raw []any) (any, error) {
		v, err := value(raw)
		if err != nil || v == nil {
			return nil, err
		}
		text := valueText(v)
		if substring {
			return substringText(text, position, length, limited), nil
		}
		return stringEdge(v, text, position, right), nil
	}
}

func rawSliceBounds(call *FuncCall) (start, length int, ok bool) {
	substring := call.Name == "SUBSTR" || call.Name == "SUBSTRING"
	if len(call.Args) != 2 && !(substring && len(call.Args) == 3) {
		return 0, 0, false
	}
	start, ok = rawStringPosition(call.Args[1])
	if ok && len(call.Args) == 3 {
		length, ok = rawStringPosition(call.Args[2])
	}
	return start, length, ok
}

func rawStringLiteral(expr Expr) (string, bool) {
	literal, ok := expr.(*Literal)
	if !ok || literal.Parameter {
		return "", false
	}
	text, ok := literal.Val.(string)
	return text, ok
}

func rawStringPosition(expr Expr) (int, bool) {
	var value any
	if literal, ok := expr.(*Literal); ok && !literal.Parameter {
		value = literal.Val
	} else if signed, ok := signedNumericLiteral(expr); ok && !exprContainsBoundParameter(expr) {
		value = signed
	} else {
		return 0, false
	}
	// Do not read mutable decimal values at plan time. Numeric literals
	// parsed from SQL use int, int64 or float64.
	switch val := value.(type) {
	case int:
		return val, true
	case int64:
		return int(val), true
	case float64:
		return int(val), true
	}
	return 0, false
}

func compileRawTrim(columns map[string]int, call *FuncCall) rawValueEvaluator {
	trim := bindRawTrim(columns, call)
	if trim == nil {
		return nil
	}
	return func(raw []any) (any, error) {
		original, text, err := trim.evaluate(raw)
		if err != nil || original == nil {
			return nil, err
		}
		if str, ok := original.(string); ok && len(str) == len(text) {
			return original, nil
		}
		return text, nil
	}
}

func lengthOperand(expr Expr) (input Expr, asText bool) {
	// Go's simple case mappings emit one rune per decoded rune, even for
	// malformed UTF-8. LENGTH can skip them, but must still coerce BLOBs
	// to text when a case function was present.
	for {
		fn, ok := expr.(*FuncCall)
		if !ok || (fn.Name != "UPPER" && fn.Name != "LOWER") || fn.Over != nil || fn.Filter != nil || len(fn.Args) != 1 {
			break
		}
		asText = true
		expr = fn.Args[0]
	}
	return expr, asText
}

func compileRawLength(columns map[string]int, expr Expr) rawValueEvaluator {
	expr, asText := lengthOperand(expr)
	if trim := bindRawTrim(columns, expr); trim != nil {
		return func(raw []any) (any, error) {
			original, text, err := trim.evaluate(raw)
			if err != nil || original == nil {
				return nil, err
			}
			return stringCharCount(text), nil
		}
	}
	value := compileRawValue(columns, expr)
	if value == nil {
		return nil
	}
	return func(raw []any) (any, error) {
		v, err := value(raw)
		if err != nil || v == nil {
			return nil, err
		}
		if asText {
			return stringCharCount(valueText(v)), nil
		}
		return stringLengthValue(v), nil
	}
}

// Include the high byte range as zero bits so non-ASCII input always
// stops an ASCII trim without an extra bounds check.
type asciiTrimSet [4]uint64

func (set *asciiTrimSet) contains(b byte) bool {
	return set[b/64]&(uint64(1)<<(b%64)) != 0
}

type rawTrimOperands struct {
	value, cut rawValueEvaluator
	name       string
	side       trimSide
	asciiCut   *asciiTrimSet
}

func bindRawTrim(columns map[string]int, expr Expr) *rawTrimOperands {
	call, ok := expr.(*FuncCall)
	if !ok || call.Over != nil || call.Filter != nil || len(call.Args) < 1 || len(call.Args) > 2 {
		return nil
	}
	trim := &rawTrimOperands{name: call.Name}
	switch call.Name {
	case "TRIM":
		trim.side = trimBoth
	case "LTRIM":
		trim.side = trimLeft
	case "RTRIM":
		trim.side = trimRight
	default:
		return nil
	}
	trim.value = compileRawValue(columns, call.Args[0])
	if trim.value == nil {
		return nil
	}
	if len(call.Args) == 2 {
		// Literal ASCII cutsets can be indexed by byte without decoding
		// the input. Dynamic and Unicode cutsets retain strings.Trim rules.
		if lit, ok := call.Args[1].(*Literal); ok && !lit.Parameter {
			if cut, ok := lit.Val.(string); ok && stringIsASCII(cut) {
				trim.asciiCut = new(asciiTrimSet)
				for i := 0; i < len(cut); i++ {
					trim.asciiCut[cut[i]/64] |= uint64(1) << (cut[i] % 64)
				}
				return trim
			}
		}
		trim.cut = compileRawValue(columns, call.Args[1])
		if trim.cut == nil {
			return nil
		}
	}
	return trim
}

// A nil original represents SQL NULL. Text conversion precedes cutset
// evaluation, even when that cutset is NULL or raises an error.
func (trim *rawTrimOperands) evaluate(raw []any) (original any, text string, err error) {
	value, err := trim.value(raw)
	if err != nil || value == nil {
		return nil, "", err
	}
	text = valueText(value)
	if set := trim.asciiCut; set != nil {
		if trim.side != trimRight {
			for len(text) > 0 && set.contains(text[0]) {
				text = text[1:]
			}
		}
		if trim.side != trimLeft {
			for len(text) > 0 && set.contains(text[len(text)-1]) {
				text = text[:len(text)-1]
			}
		}
		return value, text, nil
	}
	cutset := ""
	if trim.cut != nil {
		cut, err := trim.cut(raw)
		if err != nil || cut == nil {
			return nil, "", err
		}
		var ok bool
		cutset, ok = cut.(string)
		if !ok {
			return nil, "", fmt.Errorf("%s cutset must be a string", trim.name)
		}
		if cutset == "" {
			return value, text, nil
		}
	}
	return value, trimText(text, cutset, trim.side), nil
}

func compileRawBetween(columns map[string]int, expr *BetweenExpr) rawValueEvaluator {
	value := compileRawValue(columns, expr.Expr)
	lo, hi := compileRawValue(columns, expr.Lo), compileRawValue(columns, expr.Hi)
	if value == nil || lo == nil || hi == nil {
		return nil
	}
	negate := expr.Negate
	return func(raw []any) (any, error) {
		v, err := value(raw)
		if err != nil {
			return nil, err
		}
		lower, err := lo(raw)
		if err != nil {
			return nil, err
		}
		upper, err := hi(raw)
		if err != nil {
			return nil, err
		}
		return betweenResult(v, lower, upper, negate)
	}
}
