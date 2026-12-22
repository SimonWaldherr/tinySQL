// String, JSON and conditional scalar functions: case conversion, trimming,
// padding, substring and search, formatting, CAST, COALESCE/NULLIF/IF, and the
// JSON accessors.
package engine

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

func evalCoalesce(env ExecEnv, args []Expr, row Row) (any, error) {
	for _, a := range args {
		v, err := evalExpr(env, a, row)
		if err != nil {
			return nil, err
		}
		if v != nil {
			return v, nil
		}
	}
	return nil, nil
}

func evalNullif(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("NULLIF expects 2 args")
	}
	lv, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	rv, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	return nullifValues(lv, rv)
}

// Keep generic and raw NULLIF comparison/coercion semantics identical, and
// return the original left value and type when the operands differ.
func nullifValues(lv, rv any) (any, error) {
	if lv == nil {
		return nil, nil
	}
	if rv == nil {
		return lv, nil
	}
	cmp, err := compare(lv, rv)
	if err != nil {
		return nil, err
	}
	if cmp == 0 {
		return nil, nil
	}
	return lv, nil
}

func evalJSONGet(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("JSON_GET expects (json, path)")
	}
	jv, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	pv, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	ps, _ := pv.(string)
	return jsonGet(jv, ps), nil
}

func evalJSONExtended(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	switch ex.Name {
	case "JSON_SET":
		if len(ex.Args) != 3 {
			return nil, fmt.Errorf("JSON_SET expects (json, path, value)")
		}
		jv, err := evalExpr(env, ex.Args[0], row)
		if err != nil {
			return nil, err
		}
		pv, err := evalExpr(env, ex.Args[1], row)
		if err != nil {
			return nil, err
		}
		val, err := evalExpr(env, ex.Args[2], row)
		if err != nil {
			return nil, err
		}
		ps, _ := pv.(string)
		return setJSONParts(jv, cachedJSONPath(ps), val, true), nil

	case "JSON_EXTRACT":
		// Alias for JSON_GET
		if len(ex.Args) != 2 {
			return nil, fmt.Errorf("JSON_EXTRACT expects (json, path)")
		}
		jv, err := evalExpr(env, ex.Args[0], row)
		if err != nil {
			return nil, err
		}
		pv, err := evalExpr(env, ex.Args[1], row)
		if err != nil {
			return nil, err
		}
		ps, _ := pv.(string)
		return jsonGet(jv, ps), nil
	}
	return nil, fmt.Errorf("unknown JSON function: %s", ex.Name)
}

func evalCountSingle(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if ex.Star {
		return 1, nil
	}
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("COUNT expects 1 arg")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return 0, nil
	}
	return 1, nil
}

func evalAggregateSingle(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("%s expects 1 arg", ex.Name)
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	return v, nil
}

func triToValue(t int) any {
	if t == tvTrue {
		return true
	}
	if t == tvFalse {
		return false
	}
	return nil
}

// String manipulation functions
// trimSide selects which side(s) a trim function removes characters from.
type trimSide uint8

const (
	trimLeft trimSide = 1 << iota
	trimRight
	trimBoth = trimLeft | trimRight
)

// evalTrimCommon implements TRIM/LTRIM/RTRIM(str [, cutset]).
// NULL input yields NULL; non-string inputs are coerced to their text form
// (SQLite/MySQL behaviour, e.g. LTRIM(123) = '123'); the default cutset is
// Unicode whitespace (unicode.IsSpace), consistent across all three functions.
func evalTrimCommon(env ExecEnv, name string, side trimSide, args []Expr, row Row) (any, error) {
	if len(args) < 1 || len(args) > 2 {
		return nil, fmt.Errorf("%s expects 1 or 2 arguments", name)
	}

	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	str := valueText(val)

	cutset := ""
	if len(args) == 2 {
		cutsetVal, err := evalExpr(env, args[1], row)
		if err != nil {
			return nil, err
		}
		if cutsetVal == nil {
			return nil, nil
		}
		if cutsetStr, ok := cutsetVal.(string); ok {
			cutset = cutsetStr
		} else {
			return nil, fmt.Errorf("%s cutset must be a string", name)
		}
		// An explicit empty cutset contains no characters to remove. It is
		// different from omitting the argument, which trims whitespace.
		if cutset == "" {
			return str, nil
		}
	}

	return trimStringValue(val, str, cutset, side)
}

func trimStringValue(val any, str, cutset string, side trimSide) (any, error) {
	trimmed := trimText(str, cutset, side)
	// Reuse an unchanged string's interface box on the ordinary scalar path.
	if _, ok := val.(string); ok && len(trimmed) == len(str) {
		return val, nil
	}
	return trimmed, nil
}

func trimText(str, cutset string, side trimSide) string {
	if cutset == "" {
		// Inspect only the requested edge. An ASCII check of the entire
		// string would make trimming a short prefix/suffix scale with the
		// untouched text. Decode Unicode only if the edge reaches it.
		switch side {
		case trimLeft:
			return trimLeftSpace(str)
		case trimRight:
			return trimRightSpace(str)
		default:
			return strings.TrimSpace(str)
		}
	} else {
		switch side {
		case trimLeft:
			return strings.TrimLeft(str, cutset)
		case trimRight:
			return strings.TrimRight(str, cutset)
		default:
			return strings.Trim(str, cutset)
		}
	}
}

// asciiIsSpace matches unicode.IsSpace for ASCII bytes.
func asciiIsSpace(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\v', '\f', '\r':
		return true
	}
	return false
}

func trimLeftSpace(str string) string {
	i := 0
	for i < len(str) && asciiIsSpace(str[i]) {
		i++
	}
	if i < len(str) && str[i] >= utf8.RuneSelf {
		return strings.TrimLeftFunc(str[i:], unicode.IsSpace)
	}
	return str[i:]
}

func trimRightSpace(str string) string {
	i := len(str)
	for i > 0 && asciiIsSpace(str[i-1]) {
		i--
	}
	if i > 0 && str[i-1] >= utf8.RuneSelf {
		return strings.TrimRightFunc(str[:i], unicode.IsSpace)
	}
	return str[:i]
}

func evalLTrim(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalTrimCommon(env, "LTRIM", trimLeft, args, row)
}

func evalRTrim(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalTrimCommon(env, "RTRIM", trimRight, args, row)
}

func evalTrim(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalTrimCommon(env, "TRIM", trimBoth, args, row)
}

// ISNULL function - returns TRUE if argument is NULL, FALSE otherwise
func evalIsNullFunc(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("ISNULL expects 1 argument")
	}

	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}

	return val == nil, nil
}

func evalUpper(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("UPPER expects 1 argument")
	}

	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}

	return caseStringValue(val, true), nil
}

func evalLower(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("LOWER expects 1 argument")
	}

	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}

	return caseStringValue(val, false), nil
}

// caseStringValue preserves the argument box when conversion changes nothing.
func caseStringValue(val any, upper bool) any {
	if val == nil {
		return nil
	}
	return caseStringText(val, valueText(val), upper)
}

func caseStringText(val any, text string, upper bool) any {
	converted := mapStringCase(text, upper)
	if original, ok := val.(string); ok && converted == original {
		return val
	}
	return converted
}

func mapStringCase(str string, upper bool) string {
	if upper {
		return strings.ToUpper(str)
	}
	return strings.ToLower(str)
}

func stringEdge(val any, str string, n int, right bool) any {
	part := stringEdgeView(str, n, right)
	if _, ok := val.(string); ok && part == str {
		return val
	}
	return projectedText(str, part)
}

// Filters consume the view immediately. Only truncated edges normalize
// malformed UTF-8, matching the original rune-slice semantics.
func stringEdgeView(str string, n int, right bool) string {
	if n <= 0 {
		return ""
	}
	boundary := 0
	if right {
		boundary = len(str)
	}
	invalid := false
	for i := 0; i < n; i++ {
		if (!right && boundary == len(str)) || (right && boundary == 0) {
			break
		}
		if right {
			if str[boundary-1] < utf8.RuneSelf {
				boundary--
				continue
			}
			r, width := utf8.DecodeLastRuneInString(str[:boundary])
			boundary -= width
			invalid = invalid || (r == utf8.RuneError && width == 1)
		} else {
			if str[boundary] < utf8.RuneSelf {
				boundary++
				continue
			}
			r, width := utf8.DecodeRuneInString(str[boundary:])
			boundary += width
			invalid = invalid || (r == utf8.RuneError && width == 1)
		}
	}
	if (!right && boundary == len(str)) || (right && boundary == 0) {
		return str
	}
	part := str[:boundary]
	if right {
		part = str[boundary:]
	}
	if invalid {
		return string([]rune(part))
	}
	return part
}

// A tiny projected value should not retain a large source string.
// Filters that consume the view immediately can skip this copy.
func projectedText(str, part string) string {
	if len(str) > 4096 && len(part) < len(str)/4 {
		return strings.Clone(part)
	}
	return part
}

func evalConcat(env ExecEnv, args []Expr, row Row) (any, error) {
	return joinTextValues("", len(args), func(i int) (any, error) { return evalExpr(env, args[i], row) })
}

func evalLength(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("LENGTH expects 1 argument")
	}

	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}

	return stringLengthValue(val), nil
}

func stringIsASCII(str string) bool {
	return stringASCIIPrefixLen(str) == len(str)
}

// Check eight bytes at a time without decoding runes or using unsafe loads.
// A set high bit stops the word scan; the byte loop finds the exact boundary.
func stringASCIIPrefixLen(str string) int {
	i := 0
	for len(str)-i >= 8 {
		chunk := str[i:]
		_ = chunk[7] // One bounds check for all eight bytes.
		word := uint64(chunk[0]) | uint64(chunk[1])<<8 | uint64(chunk[2])<<16 | uint64(chunk[3])<<24 |
			uint64(chunk[4])<<32 | uint64(chunk[5])<<40 | uint64(chunk[6])<<48 | uint64(chunk[7])<<56
		if word&0x8080808080808080 != 0 {
			break
		}
		i += 8
	}
	for i < len(str) && str[i] < utf8.RuneSelf {
		i++
	}
	return i
}

// Count a known ASCII prefix directly and decode only the remaining suffix.
// RuneCountInString retains one character per malformed UTF-8 byte.
func stringCharCount(str string) int {
	prefix := stringASCIIPrefixLen(str)
	if prefix == len(str) {
		return prefix
	}
	return prefix + utf8.RuneCountInString(str[prefix:])
}

//nolint:gocyclo // SUBSTRING handling covers varying arity, coercion, and bounds checks.
func evalSubstring(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) < 2 || len(args) > 3 {
		return nil, fmt.Errorf("SUBSTRING expects 2 or 3 arguments")
	}

	// Get string value
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}

	str := valueText(val)

	// Get start position (1-indexed in SQL)
	startVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	if startVal == nil {
		return nil, nil
	}
	startAny, err := coerceToInt(startVal)
	if err != nil {
		return nil, fmt.Errorf("SUBSTRING start position must be numeric")
	}
	start, ok := startAny.(int)
	if !ok {
		return nil, fmt.Errorf("SUBSTRING start position must be an integer")
	}
	var length int
	if len(args) == 3 {
		lengthVal, err := evalExpr(env, args[2], row)
		if err != nil {
			return nil, err
		}
		if lengthVal == nil {
			return nil, nil
		}
		lengthAny, err := coerceToInt(lengthVal)
		if err != nil {
			return nil, fmt.Errorf("SUBSTRING length must be numeric")
		}
		length, ok = lengthAny.(int)
		if !ok {
			return nil, fmt.Errorf("SUBSTRING length must be an integer")
		}
	}
	return substringText(str, start, length, len(args) == 3), nil
}

func substringText(str string, start, length int, limited bool) string {
	return projectedText(str, substringView(str, start, length, limited))
}

func substringView(str string, start, length int, limited bool) string {
	if limited && length <= 0 {
		return ""
	}
	startByte := 0
	if start > 0 {
		startByte = substringByteOffset(str, start-1)
	} else if start < 0 && start > -len(str) {
		// Count back from the end. Any position beyond the byte length
		// is also beyond the character length, including MinInt.
		startByte = len(str)
		for ; start < 0 && startByte > 0; start++ {
			width := 1
			if str[startByte-1] >= utf8.RuneSelf {
				_, width = utf8.DecodeLastRuneInString(str[:startByte])
			}
			startByte -= width
		}
	}
	endByte := len(str)
	if limited {
		endByte = startByte + substringByteOffset(str[startByte:], length)
	}
	part := str[startByte:endByte]
	if !utf8.ValidString(part) {
		// Preserve the original []rune conversion's handling of malformed UTF-8.
		return string([]rune(part))
	}
	return part
}

// substringByteOffset locates a character boundary without scanning the suffix.
func substringByteOffset(str string, count int) int {
	pos := 0
	for ; count > 0 && pos < len(str); count-- {
		width := 1
		if str[pos] >= utf8.RuneSelf {
			_, width = utf8.DecodeRuneInString(str[pos:])
		}
		pos += width
	}
	return pos
}

func evalLeft(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("LEFT expects 2 arguments")
	}

	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}

	str := valueText(val)

	lenVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	if lenVal == nil {
		return nil, nil
	}
	lenAny, err := coerceToInt(lenVal)
	if err != nil {
		return nil, fmt.Errorf("LEFT length must be numeric")
	}
	length, ok := lenAny.(int)
	if !ok {
		return nil, fmt.Errorf("LEFT length must be an integer")
	}

	return stringEdge(val, str, length, false), nil
}

func evalRight(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("RIGHT expects 2 arguments")
	}

	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}

	str := valueText(val)

	lenVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	if lenVal == nil {
		return nil, nil
	}
	lenAny, err := coerceToInt(lenVal)
	if err != nil {
		return nil, fmt.Errorf("RIGHT length must be numeric")
	}
	length, ok := lenAny.(int)
	if !ok {
		return nil, fmt.Errorf("RIGHT length must be an integer")
	}

	return stringEdge(val, str, length, true), nil
}

func evalReplace(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 3 {
		return nil, fmt.Errorf("REPLACE expects 3 arguments: (string, from, to)")
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	str := valueText(val)

	fromVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	if fromVal == nil {
		return nil, nil
	}
	from := valueText(fromVal)

	toVal, err := evalExpr(env, args[2], row)
	if err != nil {
		return nil, err
	}
	if toVal == nil {
		return nil, nil
	}
	to := valueText(toVal)

	return replaceText(val, str, from, to), nil
}

func replaceText(original any, str, from, to string) any {
	if from == "" || from == to || !strings.Contains(str, from) {
		if _, ok := original.(string); ok {
			return original
		}
		return str
	}
	return strings.ReplaceAll(str, from, to)
}

func evalInstr(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("INSTR expects 2 arguments: (string, search)")
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	str := valueText(val)

	searchVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	if searchVal == nil {
		return nil, nil
	}
	return instrPosition(str, valueText(searchVal)), nil
}

func instrPosition(str, search string) int {
	idx := strings.Index(str, search)
	if idx == -1 {
		return 0
	}
	return stringCharCount(str[:idx]) + 1 // 1-based character index
}

func evalReverse(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("REVERSE expects 1 argument")
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	return reverseText(valueText(val)), nil
}

// Walk backward by code point. DecodeLastRuneInString replaces each
// malformed byte with U+FFFD, matching conversion through []rune.
func reverseText(s string) string {
	var out strings.Builder
	out.Grow(len(s))
	for len(s) > 0 {
		last := len(s) - 1
		if s[last] < utf8.RuneSelf {
			out.WriteByte(s[last])
			s = s[:last]
			continue
		}
		_, width := utf8.DecodeLastRuneInString(s)
		if width == 1 {
			out.WriteRune(utf8.RuneError)
		} else {
			out.WriteString(s[len(s)-width:])
		}
		s = s[:len(s)-width]
	}
	return out.String()
}

func evalRepeat(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("REPEAT expects 2 arguments: (string, count)")
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	str := valueText(val)

	countVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	if countVal == nil {
		return nil, nil
	}
	countAny, err := coerceToInt(countVal)
	if err != nil {
		return nil, fmt.Errorf("REPEAT count must be numeric")
	}
	count, ok := countAny.(int)
	if !ok || count < 0 {
		return "", nil
	}
	if len(str) > 0 && count > int(^uint(0)>>1)/len(str) {
		return nil, fmt.Errorf("REPEAT result is too large")
	}
	return strings.Repeat(str, count), nil
}

func evalPrintf(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) < 1 {
		return nil, fmt.Errorf("PRINTF expects at least 1 argument")
	}
	formatVal, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	format := valueText(formatVal)

	fmtArgs := make([]any, len(args)-1)
	for i := 1; i < len(args); i++ {
		v, err := evalExpr(env, args[i], row)
		if err != nil {
			return nil, err
		}
		fmtArgs[i-1] = v
	}
	return fmt.Sprintf(format, fmtArgs...), nil
}

func evalLpad(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalPad(env, args, row, "LPAD")
}

func evalRpad(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalPad(env, args, row, "RPAD")
}

func evalPad(env ExecEnv, args []Expr, row Row, name string) (any, error) {
	if len(args) < 2 || len(args) > 3 {
		return nil, fmt.Errorf("%s expects 2-3 arguments: (string, length[, pad])", name)
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil || val == nil {
		return nil, err
	}
	str := valueText(val)

	lenVal, err := evalExpr(env, args[1], row)
	if err != nil || lenVal == nil {
		return nil, err
	}
	lenAny, err := coerceToInt(lenVal)
	if err != nil {
		return nil, fmt.Errorf("%s length must be numeric", name)
	}
	length, ok := lenAny.(int)
	if !ok || length < 0 {
		return "", nil
	}

	pad := " "
	if len(args) == 3 {
		padVal, err := evalExpr(env, args[2], row)
		if err != nil || padVal == nil {
			return nil, err
		}
		pad = valueText(padVal)
	}
	return padValue(name, val, str, pad, length)
}

func padValue(name string, val any, str, pad string, length int) (any, error) {
	// Even four-byte code points fill this width. Avoid counting a long
	// input to return only a short prefix.
	if length <= len(str)/utf8.UTFMax {
		return stringEdge(val, str, length, false), nil
	}
	count := stringCharCount(str)
	if count > length {
		return stringEdge(val, str, length, false), nil
	}
	if count == length || pad == "" {
		if _, ok := val.(string); ok {
			return val, nil
		}
		return str, nil
	}
	return padText(name, str, pad, length-count)
}

// Grow the output once, including the character-aligned tail of the last
// repeat. Check sizes before multiplication, including the original text.
func padText(name, str, pad string, needed int) (any, error) {
	const maxInt = int(^uint(0) >> 1)
	width := stringCharCount(pad)
	copies := needed / width
	tail := substringByteOffset(pad, needed%width)
	limit := maxInt - len(str)
	if tail >= limit || copies > (limit-1-tail)/len(pad) {
		return nil, fmt.Errorf("%s result is too large", name)
	}
	size := copies*len(pad) + tail
	if !utf8.ValidString(pad) {
		// Malformed bytes may form a valid rune across a boundary.
		// Preserve the original repeat-then-truncate order in that case.
		if copies >= maxInt/len(pad) {
			return nil, fmt.Errorf("%s result is too large", name)
		}
		repeated := strings.Repeat(pad, copies+1)
		pad = stringEdgeView(repeated, needed, false)
		size = len(pad)
		if size >= limit {
			return nil, fmt.Errorf("%s result is too large", name)
		}
	}

	var out strings.Builder
	out.Grow(len(str) + size)
	if name == "RPAD" {
		out.WriteString(str)
	}
	// Reuse the written prefix to double the fill on each iteration.
	start := out.Len()
	out.WriteString(pad[:min(size, len(pad))])
	for out.Len()-start < size {
		n := out.Len() - start
		out.WriteString(out.String()[start : start+min(n, size-n)])
	}
	if name == "LPAD" {
		out.WriteString(str)
	}
	return out.String(), nil
}

func evalIf(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 3 {
		return nil, fmt.Errorf("IF expects 3 arguments: (condition, true_value, false_value)")
	}
	cond, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if ifConditionTrue(cond) {
		return evalExpr(env, args[1], row)
	}
	return evalExpr(env, args[2], row)
}

// IF has its own established coercions; share them with the raw evaluator.
func ifConditionTrue(cond any) bool {
	switch v := cond.(type) {
	case bool:
		return v
	case int:
		return v != 0
	case float64:
		return v != 0
	case string:
		return v != "" && v != "0" && strings.ToLower(v) != "false"
	default:
		return cond != nil
	}
}

func evalSpace(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("SPACE expects 1 argument")
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	n, ok := numeric(val)
	if !ok {
		return nil, fmt.Errorf("SPACE: argument must be numeric")
	}
	if n < 0 {
		return "", nil
	}
	return strings.Repeat(" ", int(n)), nil
}

func evalAscii(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("ASCII expects 1 argument")
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	s := valueText(val)
	if len(s) == 0 {
		return 0, nil
	}
	return int(s[0]), nil
}

func evalChar(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("CHAR expects 1 argument")
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	n, ok := numeric(val)
	if !ok {
		return nil, fmt.Errorf("CHAR: argument must be numeric")
	}
	if n < 0 || n > 127 {
		return "", nil
	}
	return string(rune(int(n))), nil
}

func evalInitcap(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("INITCAP expects 1 argument")
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	s := valueText(val)
	words := strings.Fields(s)
	for i, word := range words {
		if first, width := utf8.DecodeRuneInString(word); width > 0 {
			words[i] = strings.ToUpper(string(first)) + strings.ToLower(word[width:])
		}
	}
	return strings.Join(words, " "), nil
}

// splitPartAt selects a zero-based field without materializing all fields.
func splitPartAt(s, delim string, idx int) string {
	if idx < 0 {
		return ""
	}
	if delim == "" {
		start := substringByteOffset(s, idx)
		if start == len(s) {
			return ""
		}
		_, width := utf8.DecodeRuneInString(s[start:])
		return s[start : start+width]
	}
	start := 0
	for i := 0; i < idx; i++ {
		pos := strings.Index(s[start:], delim)
		if pos < 0 {
			return ""
		}
		start += pos + len(delim)
	}
	if end := strings.Index(s[start:], delim); end >= 0 {
		return s[start : start+end]
	}
	return s[start:]
}

func evalSplitPart(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 3 {
		return nil, fmt.Errorf("SPLIT_PART expects 3 arguments: (string, delimiter, part)")
	}
	strVal, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	delimVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	partVal, err := evalExpr(env, args[2], row)
	if err != nil {
		return nil, err
	}
	return splitPartValue(strVal, delimVal, partVal)
}

func splitPartValue(strVal, delimVal, partVal any) (any, error) {
	if strVal == nil || delimVal == nil || partVal == nil {
		return nil, nil
	}
	s := valueText(strVal)
	delim := valueText(delimVal)
	part, ok := numeric(partVal)
	if !ok {
		return nil, fmt.Errorf("SPLIT_PART: part must be numeric")
	}
	idx := int(part) - 1 // 1-indexed
	return projectedText(s, splitPartAt(s, delim, idx)), nil
}

func evalQuote(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("QUOTE expects 1 argument")
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return "NULL", nil
	}
	s := valueText(val)
	escaped := strings.ReplaceAll(s, "'", "''")
	return "'" + escaped + "'", nil
}

func evalConcatWs(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) < 2 {
		return nil, fmt.Errorf("CONCAT_WS expects at least 2 arguments")
	}
	sepVal, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if sepVal == nil {
		return nil, nil
	}
	return joinTextValues(valueText(sepVal), len(args)-1, func(i int) (any, error) { return evalExpr(env, args[i+1], row) })
}

// Keep short argument lists on the stack. Join sizes the result after
// evaluating each argument once, skipping NULL but retaining empty fields.
func joinTextValues(sep string, n int, value func(int) (any, error)) (any, error) {
	var local [8]string
	fields := local[:0]
	if n > len(local) {
		fields = make([]string, 0, n)
	}
	for i := 0; i < n; i++ {
		v, err := value(i)
		if err != nil {
			return nil, err
		}
		if v != nil {
			fields = append(fields, valueText(v))
		}
	}
	return strings.Join(fields, sep), nil
}

func evalPosition(env ExecEnv, args []Expr, row Row) (any, error) {
	// POSITION(substring IN string) - 1-indexed, returns 0 if not found
	if len(args) != 2 {
		return nil, fmt.Errorf("POSITION expects 2 arguments: (substring, string)")
	}
	subVal, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	strVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	if subVal == nil || strVal == nil {
		return nil, nil
	}
	return instrPosition(valueText(strVal), valueText(subVal)), nil
}

func evalLocate(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("LOCATE expects 2 arguments: (substring, string)")
	}
	// LOCATE has the reverse argument order of INSTR.
	return evalInstr(env, []Expr{args[1], args[0]}, row)
}

func evalTypeof(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("TYPEOF expects 1 argument")
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return "null", nil
	}
	switch val.(type) {
	case int, int8, int16, int32, int64:
		return "integer", nil
	case uint, uint8, uint16, uint32, uint64:
		return "integer", nil
	case float32, float64:
		return "real", nil
	case bool:
		return "boolean", nil
	case string:
		return "text", nil
	case time.Time:
		return "datetime", nil
	case []any, map[string]any:
		return "json", nil
	default:
		return fmt.Sprintf("%T", val), nil
	}
}

func evalCast(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalCastArgs(args, func(e Expr) (any, error) { return evalExpr(env, e, row) })
}

// Keep CAST's target as syntax, and share conversion/error ordering between
// the row-map evaluator and the raw-row aggregation/projection paths.
func evalCastArgs(args []Expr, eval func(Expr) (any, error)) (any, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("CAST expects 2 arguments")
	}

	val, err := eval(args[0])
	if err != nil {
		return nil, err
	}

	typeExpr, ok := args[1].(*VarRef)
	if !ok {
		lit, ok := args[1].(*Literal)
		if !ok {
			return nil, fmt.Errorf("CAST type must be a type name")
		}
		typeStr, ok := lit.Val.(string)
		if !ok {
			return nil, fmt.Errorf("CAST type must be a string")
		}
		return castValue(val, strings.ToUpper(typeStr))
	}

	return castValue(val, strings.ToUpper(typeExpr.Name))
}

func castValue(val any, targetType string) (any, error) {
	if val == nil {
		return nil, nil
	}

	switch targetType {
	case "TEXT", "STRING", "VARCHAR", "CHAR":
		if _, ok := val.(string); ok {
			return val, nil
		}
		return valueText(val), nil
	case "INT", "INTEGER":
		return coerceToInt(val)
	case "FLOAT", "REAL", "DOUBLE", "NUMERIC":
		if f, ok := numeric(val); ok {
			return f, nil
		}
		str := valueText(val)
		return strconv.ParseFloat(str, 64)
	case "BOOL", "BOOLEAN":
		switch v := val.(type) {
		case bool:
			return v, nil
		case int:
			return v != 0, nil
		case float64:
			return v != 0, nil
		case string:
			return v == "1" || strings.EqualFold(v, "true"), nil
		}
		return false, nil
	case "GEOMETRY", "GEOM":
		return coerceToGeometry(val)
	default:
		return nil, fmt.Errorf("unsupported cast type: %s", targetType)
	}
}
