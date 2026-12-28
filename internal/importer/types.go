package importer

import (
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ============================================================================
// Type Inference - Detect column types from sample data
// ============================================================================

// inferColumnTypes analyzes sample data to determine the best tinySQL column type
// for each column. It tries in order: BOOL → INT → FLOAT → TIME → TEXT.
func inferColumnTypes(sampleData [][]string, numCols int, opts *ImportOptions) []storage.ColType {
	return inferColumnTypesBy(len(sampleData), numCols, func(row, col int) string {
		if col < len(sampleData[row]) {
			return sampleData[row][col]
		}
		return ""
	}, opts)
}

// inferColumnTypesBy reads sample cells directly from column-addressable data.
func inferColumnTypesBy(numRows, numCols int, valueAt func(row, col int) string, opts *ImportOptions) []storage.ColType {
	types := make([]storage.ColType, numCols)
	nulls := newNullMatcher(opts.NullLiterals)

	for colIdx := range types {
		votes := make(map[storage.ColType]int)
		for rowIdx := range numRows {
			val := strings.TrimSpace(valueAt(rowIdx, colIdx))
			if nulls.contains(val) {
				continue
			}
			kind := detectValueType(val, opts.DateTimeFormats)
			votes[kind]++
			// Once over one fifth of the entire sample is TEXT, no other
			// type can reach 80% of the non-NULL values, even if all the
			// remaining rows agree. At exactly one fifth it still can.
			if kind == storage.TextType && votes[kind] > numRows/5 {
				break
			}
		}
		types[colIdx] = determineColumnType(votes)
	}

	return types
}

// inferOrDefaultColumnTypes runs inferColumnTypes when opts.TypeInference is
// set, otherwise returns numCols columns all typed as storage.TextType.
func inferOrDefaultColumnTypes(sample [][]string, numCols int, opts *ImportOptions) []storage.ColType {
	if opts.TypeInference {
		return inferColumnTypes(sample, numCols, opts)
	}
	colTypes := make([]storage.ColType, numCols)
	for i := range colTypes {
		colTypes[i] = storage.TextType
	}
	return colTypes
}

// detectValueType attempts to parse a single value and returns its most specific type.
func detectValueType(val string, dateFormats []string) storage.ColType {
	if val == "" {
		return storage.TextType
	}

	// Boolean detection
	if isBoolLike(val) {
		return storage.BoolType
	}

	// Integer detection (including negative)
	number := strings.TrimSpace(val)
	if isIntLike(number) {
		return storage.IntType
	}

	// Float detection
	if isFloatLike(number) {
		return storage.Float64Type
	}

	// Time detection
	if isTimeLike(val, dateFormats) {
		return storage.TimeType
	}

	// Default to text
	return storage.TextType
}

// Helper: isBoolLike returns true for common boolean representations.
func isBoolLike(val string) bool {
	lower := strings.ToLower(strings.TrimSpace(val))
	switch lower {
	case "true", "false", "yes", "no":
		return true
	case "t", "f", "y", "n":
		return len(val) == 1
	default:
		return false
	}
}

func startsDecimal(c byte) bool {
	return c >= '0' && c <= '9' || c == '+' || c == '-'
}

// Helper: isIntLike returns true if the value parses as an integer.
func isIntLike(val string) bool {
	if val == "" || !startsDecimal(val[0]) || strings.ContainsAny(val, ".eE") {
		return false
	}
	_, err := strconv.ParseInt(val, 10, 64)
	return err == nil
}

// Helper: isFloatLike returns true if the value parses as a float.
func isFloatLike(val string) bool {
	if val == "" {
		return false
	}
	// Avoid allocating a strconv.NumError for every ordinary text cell.
	if !startsDecimal(val[0]) && val[0] != '.' {
		return strings.EqualFold(val, "NaN") || strings.EqualFold(val, "Inf") || strings.EqualFold(val, "Infinity")
	}
	_, err := strconv.ParseFloat(val, 64)
	return err == nil
}

// Helper: isTimeLike attempts to parse the value against provided layouts.
func isTimeLike(val string, layouts []string) bool {
	var first byte
	if val != "" {
		first = val[0]
	}
	startsWithDigit := first >= '0' && first <= '9'
	startsWithWeekday := strings.ContainsRune("mtwfs", rune(first|0x20))
	for _, l := range layouts {
		// A numeric token or literal needs an ASCII digit. A Mon/Monday
		// token starts with a weekday initial, including M if Mon is literal.
		// Leave all other layout prefixes to time.Parse.
		if !startsWithDigit && l != "" && l[0] >= '0' && l[0] <= '9' {
			continue
		}
		if !startsWithWeekday && strings.HasPrefix(l, "Mon") {
			continue
		}
		if _, err := time.Parse(l, val); err == nil {
			return true
		}
	}
	return false
}

// determineColumnType picks the final type based on vote counts.
// Pick the most specific type that covers at least 80% of non-NULL values.
func determineColumnType(votes map[storage.ColType]int) storage.ColType {
	if len(votes) == 0 {
		return storage.TextType
	}

	totalVotes := 0
	for _, count := range votes {
		totalVotes += count
	}

	if totalVotes == 0 {
		return storage.TextType
	}

	// Type precedence: specific → general
	// BOOL and TIME are very specific, so require high confidence
	// INT is promoted to FLOAT if mixed
	// Everything else defaults to TEXT

	boolCount := votes[storage.BoolType]
	intCount := votes[storage.IntType]
	floatCount := votes[storage.Float64Type]
	timeCount := votes[storage.TimeType]

	threshold := float64(totalVotes) * 0.80

	// If 80%+ are boolean, use BOOL
	if float64(boolCount) >= threshold {
		return storage.BoolType
	}

	// If 80%+ are time, use TIME
	if float64(timeCount) >= threshold {
		return storage.TimeType
	}

	// If 80%+ are int, use INT (unless there are floats)
	if float64(intCount) >= threshold && floatCount == 0 {
		return storage.IntType
	}

	// If 80%+ are int or float combined, use FLOAT
	if float64(intCount+floatCount) >= threshold {
		return storage.Float64Type
	}

	// Default to TEXT
	return storage.TextType
}

type nullMatcher struct {
	literals []string
	maxBytes int
}

func newNullMatcher(literals []string) nullMatcher {
	if len(literals) == 0 {
		return nullMatcher{}
	}
	m := nullMatcher{literals: make([]string, len(literals))}
	for i, literal := range literals {
		literal = strings.ToLower(strings.TrimSpace(literal))
		m.literals[i] = literal
		// Lowercasing preserves the rune count, even when it changes the
		// byte length (for example, on the Kelvin sign).
		m.maxBytes = max(m.maxBytes, utf8.UTFMax*utf8.RuneCountInString(literal))
	}
	return m
}

// contains matches a trimmed value against the prepared NULL literals.
func (m nullMatcher) contains(value string) bool {
	return len(value) <= m.maxBytes && slices.Contains(m.literals, strings.ToLower(value))
}

// convertValue converts a string value to the appropriate Go type based on the column type.
func convertValue(val string, colType storage.ColType, dateFormats []string, nulls nullMatcher) (any, error) {
	val = strings.TrimSpace(val)

	// Handle NULL values
	if nulls.contains(val) {
		return nil, nil
	}

	switch colType {
	case storage.BoolType:
		return parseBool(val)

	case storage.IntType, storage.Int8Type, storage.Int16Type, storage.Int32Type, storage.Int64Type:
		return strconv.ParseInt(val, 10, 64)

	case storage.UintType, storage.Uint8Type, storage.Uint16Type, storage.Uint32Type, storage.Uint64Type:
		return strconv.ParseUint(val, 10, 64)

	case storage.Float32Type, storage.Float64Type, storage.FloatType:
		return strconv.ParseFloat(val, 64)

	case storage.TimeType, storage.DateType, storage.DateTimeType, storage.TimestampType:
		return parseDateTime(val, dateFormats)

	case storage.DecimalType, storage.MoneyType:
		// Use big.Rat for arbitrary precision decimal representation
		r := new(big.Rat)
		if _, ok := r.SetString(val); !ok {
			return nil, strconv.ErrSyntax
		}
		return r, nil

	case storage.UUIDType:
		u, err := uuid.Parse(val)
		if err != nil {
			return nil, err
		}
		return u, nil

	case storage.BlobType:
		// For CSV/JSON import, treat as raw bytes of the string value
		return []byte(val), nil

	case storage.XMLType:
		// Keep raw XML as string
		return val, nil

	case storage.IntervalType:
		// Parse as Go duration where possible
		if d, err := time.ParseDuration(val); err == nil {
			return d, nil
		}
		// Fallback to string
		return val, nil

	default:
		// TEXT and all other types
		return val, nil
	}
}

// parseBool handles various boolean representations.
func parseBool(val string) (bool, error) {
	lower := strings.ToLower(strings.TrimSpace(val))
	switch lower {
	case "true", "t", "yes", "y", "1":
		return true, nil
	case "false", "f", "no", "n", "0":
		return false, nil
	default:
		return strconv.ParseBool(val)
	}
}

// parseDateTime tries multiple datetime formats.
func parseDateTime(val string, formats []string) (time.Time, error) {
	for _, layout := range formats {
		if t, err := time.Parse(layout, val); err == nil {
			return t, nil
		}
	}
	return time.Time{}, strconv.ErrSyntax
}
