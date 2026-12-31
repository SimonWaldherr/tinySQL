package importer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// headerPattern matches typical column-name identifiers.
var headerPattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]*$`)

var unquotedJSONKeyPattern = regexp.MustCompile(`([{,]\s*)([a-zA-Z_][a-zA-Z0-9_]*)\s*:`)

// A completely consistent multi-column parse receives the highest possible
// delimiter score. Later candidates cannot improve it, and ties keep the
// earlier candidate.
const maxDelimiterScore = 1.2

// FuzzyImportOptions extends ImportOptions with fuzzy parsing capabilities
type FuzzyImportOptions struct {
	*ImportOptions

	// SkipInvalidRows skips rows that don't match the expected column count (default true)
	SkipInvalidRows bool

	// TrimWhitespace aggressively trims whitespace from all values (default true)
	TrimWhitespace bool

	// FixQuotes attempts to fix unmatched quotes in CSV data (default true)
	FixQuotes bool

	// CoerceTypes attempts to coerce invalid values to the expected type (default true)
	CoerceTypes bool

	// MaxSkippedRows maximum number of rows to skip before giving up (default 100)
	MaxSkippedRows int

	// AllowMixedTypes allows columns to have mixed types (converts to TEXT) (default true)
	AllowMixedTypes bool

	// FuzzyJSON attempts to parse malformed JSON (default true)
	FuzzyJSON bool

	// RemoveInvalidChars removes invalid UTF-8 characters (default true)
	RemoveInvalidChars bool

	// AutoFixDelimiters tries to detect and fix inconsistent delimiters (default true)
	AutoFixDelimiters bool
}

// FuzzyImportCSV is a more forgiving version of ImportCSV that handles malformed data
func FuzzyImportCSV(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	src io.Reader,
	opts *FuzzyImportOptions,
) (*ImportResult, error) {
	// Setup and validation
	if opts == nil {
		opts = &FuzzyImportOptions{ImportOptions: &ImportOptions{}}
	}
	applyFuzzyDefaults(opts)
	if opts.ImportOptions == nil {
		opts.ImportOptions = &ImportOptions{}
	}
	applyDefaults(opts.ImportOptions)
	if opts.TableName != "" {
		tableName = opts.TableName
	}
	if tableName == "" {
		return nil, fmt.Errorf("table name is required")
	}

	// Core pipeline split into helpers for readability and lower complexity
	result := &ImportResult{Errors: make([]string, 0)}

	cleanedData, err := cleanInputData(limitInput(ctx, src, opts.ImportOptions), opts)
	if err != nil {
		return nil, fmt.Errorf("failed to clean input data: %w", err)
	}

	delimiter, records, err := fuzzyParseCSV(cleanedData, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to parse CSV: %v", err)
	}
	result.Delimiter = delimiter
	if len(records) == 0 {
		return result, nil
	}

	headers, dataRecords := fuzzyPrepareHeaders(records, opts)
	numCols := len(headers)
	dataRecords = normalizeRecords(dataRecords, numCols, opts)

	columnTypes := fuzzyPrepareColumnTypes(len(dataRecords), numCols, opts, func(row, col int) string {
		return dataRecords[row][col]
	})
	result.ColumnNames = headers
	result.ColumnTypes = columnTypes

	if err := fuzzyEnsureTable(db, tenant, tableName, headers, columnTypes, opts); err != nil {
		return nil, err
	}

	if err := fuzzyInsertRows(db, tenant, tableName, headers, columnTypes, dataRecords, result, opts); err != nil {
		return nil, err
	}

	return result, nil
}

// Helper: prepare headers and split data records
func fuzzyPrepareHeaders(records [][]string, opts *FuzzyImportOptions) ([]string, [][]string) {
	headerMode := "auto"
	if opts.ImportOptions != nil && opts.HeaderMode != "" {
		headerMode = opts.HeaderMode
	}
	hasHeader := fuzzyDecideHeader(records, headerMode)
	if hasHeader {
		return sanitizeColumnNames(records[0]), records[1:]
	}
	numCols := len(records[0])
	return generateColumnNames(numCols), records
}

// Helper: create table if requested
func fuzzyEnsureTable(db *storage.DB, tenant, tableName string, headers []string, columnTypes []storage.ColType, opts *FuzzyImportOptions) error {
	createTable := true
	truncate := false
	if opts.ImportOptions != nil {
		createTable = opts.CreateTable
		truncate = opts.Truncate
	}
	if createTable {
		columns := make([]storage.Column, len(headers))
		for i := range headers {
			columns[i] = storage.Column{Name: headers[i], Type: columnTypes[i]}
		}
		table := storage.NewTable(tableName, columns, false)
		if err := db.Put(tenant, table); err != nil {
			return fmt.Errorf("failed to create table: %v", err)
		}
		if truncate {
			table.Rows = nil
		}
	}
	return nil
}

// Helper: insert rows with fuzzy conversion and report into result
func fuzzyInsertRows(db *storage.DB, tenant, tableName string, headers []string, columnTypes []storage.ColType, dataRecords [][]string, result *ImportResult, opts *FuzzyImportOptions) error {
	if err := db.CheckTableWrite(tenant, tableName, true); err != nil {
		return err
	}
	table, err := db.Get(tenant, tableName)
	if err != nil {
		return fmt.Errorf("failed to get table: %v", err)
	}
	numCols := len(headers)
	skippedRows := 0
	nulls := fuzzyNullMatcher(opts)
	table.Rows = slices.Grow(table.Rows, len(dataRecords))
	for rowIdx, record := range dataRecords {
		if len(record) != numCols {
			skippedRows++
			result.RowsSkipped++
			result.Errors = append(result.Errors, fmt.Sprintf("row %d: column count mismatch (expected %d, got %d)", rowIdx+1, numCols, len(record)))
			if skippedRows > opts.MaxSkippedRows {
				return fmt.Errorf("too many skipped rows (%d), aborting import", skippedRows)
			}
			continue
		}
		row := make([]interface{}, numCols)
		hasError := false
		for colIdx := 0; colIdx < numCols; colIdx++ {
			value := record[colIdx]
			if opts.TrimWhitespace {
				value = strings.TrimSpace(value)
			}
			converted, err := fuzzyConvertValue(value, columnTypes[colIdx], opts, nulls)
			if err != nil {
				if !opts.CoerceTypes {
					hasError = true
					result.Errors = append(result.Errors, fmt.Sprintf("row %d, col %s: %v", rowIdx+1, headers[colIdx], err))
					break
				}
				converted = value
			}
			row[colIdx] = converted
		}
		if hasError && !opts.SkipInvalidRows {
			return fmt.Errorf("import failed at row %d", rowIdx+1)
		}
		if !hasError {
			table.Rows = append(table.Rows, row)
			result.RowsInserted++
		} else {
			result.RowsSkipped++
		}
	}
	return nil
}

// fuzzyDecideHeader is a more lenient header detection that also checks for
// typical header patterns like lowercase/capitalized names
func fuzzyDecideHeader(records [][]string, mode string) bool {
	if v, decided := explicitOrTooShortHeader(records, mode); decided {
		return v
	}

	first := records[0]
	body := records[1:]
	cols := len(first)
	headerish := 0

	for c := 0; c < cols; c++ {
		headVal := strings.TrimSpace(first[c])

		// Check if header looks like a typical column name
		isTypicalHeader := false

		// Empty or very long is not a good header
		if len(headVal) == 0 || len(headVal) > 50 {
			continue
		}

		// Check if it's a single word or snake_case/camelCase identifier
		if headerPattern.MatchString(headVal) {
			isTypicalHeader = true
		}

		// Check if first row is NOT numeric but data IS
		headNum := looksNumeric(headVal)
		dataNum, rows := columnNumericRatio(body, c)

		// Header-like if: (typical name pattern) OR (non-numeric header with >60% numeric data)
		if isTypicalHeader {
			headerish++
		} else if rows > 0 && !headNum && float64(dataNum)/float64(rows) > 0.6 {
			headerish++
		}
	}

	return float64(headerish)/float64(cols) >= 0.5
}

// applyFuzzyDefaults sets default values for fuzzy import options
func applyFuzzyDefaults(opts *FuzzyImportOptions) {
	if opts.MaxSkippedRows == 0 {
		opts.MaxSkippedRows = 100
	}

	// Set defaults to true if not explicitly set
	opts.SkipInvalidRows = true
	opts.TrimWhitespace = true
	opts.FixQuotes = true
	opts.CoerceTypes = true
	opts.AllowMixedTypes = true
	opts.FuzzyJSON = true
	opts.RemoveInvalidChars = true
	opts.AutoFixDelimiters = true
}

// cleanInputData cleans and normalizes input data
func cleanInputData(src io.Reader, opts *FuzzyImportOptions) (string, error) {
	data, err := io.ReadAll(src)
	if err != nil {
		return "", err
	}

	str := string(data)

	// Remove BOM if present
	str = strings.TrimPrefix(str, "\ufeff")

	// Remove invalid UTF-8 characters
	if opts.RemoveInvalidChars {
		str = strings.ToValidUTF8(str, "")
	}

	// Normalize line endings
	str = strings.ReplaceAll(str, "\r\n", "\n")
	str = strings.ReplaceAll(str, "\r", "\n")

	// Keep the original string for clean files. Trim the last line too,
	// even when the file has no final newline.
	str = strings.TrimRight(str, " \t")
	if !strings.Contains(str, " \n") && !strings.Contains(str, "\t\n") {
		return str, nil
	}
	var out strings.Builder
	out.Grow(len(str))
	for {
		line, rest, more := strings.Cut(str, "\n")
		out.WriteString(strings.TrimRight(line, " \t"))
		if !more {
			return out.String(), nil
		}
		out.WriteByte('\n')
		str = rest
	}
}

// fuzzyParseCSV attempts to parse CSV data with various strategies
func fuzzyParseCSV(data string, opts *FuzzyImportOptions) (rune, [][]string, error) {
	// Try standard delimiters
	delimiters := opts.DelimiterCandidates
	if len(delimiters) == 0 {
		delimiters = []rune{',', ';', '\t', '|'}
	}

	var bestDelimiter rune
	var bestRecords [][]string
	var bestScore float64

	for _, delim := range delimiters {
		records, score := tryParseWithDelimiter(data, delim, opts)
		if score > bestScore && len(records) > 0 {
			bestScore = score
			bestDelimiter = delim
			bestRecords = records
			if score == maxDelimiterScore {
				break
			}
		}
	}

	if len(bestRecords) == 0 {
		return ',', nil, fmt.Errorf("failed to parse CSV with any delimiter")
	}

	return bestDelimiter, bestRecords, nil
}

// tryParseWithDelimiter attempts to parse CSV with a specific delimiter
func tryParseWithDelimiter(data string, delim rune, opts *FuzzyImportOptions) ([][]string, float64) {
	reader := csv.NewReader(strings.NewReader(data))
	reader.Comma = delim
	reader.LazyQuotes = true
	reader.TrimLeadingSpace = true
	reader.FieldsPerRecord = -1 // Allow variable fields

	var records [][]string
	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			// Try to fix the record
			if opts.FixQuotes {
				continue // Skip problematic records
			}
			return nil, 0
		}
		records = append(records, record)
	}

	if len(records) == 0 {
		return nil, 0
	}

	// Score based on consistency of column counts
	columnCounts := make(map[int]int)
	for _, record := range records {
		columnCounts[len(record)]++
	}

	// Find most common column count
	maxCount := 0
	var mostCommonCols int
	for cols, count := range columnCounts {
		if count > maxCount {
			maxCount = count
			mostCommonCols = cols
		}
	}

	// Score is the percentage of rows with the most common column count
	score := float64(maxCount) / float64(len(records))

	// Bonus if most common column count is > 1
	if mostCommonCols > 1 {
		score *= maxDelimiterScore
	}

	return records, score
}

// normalizeRecords ensures all records have the same number of columns
func normalizeRecords(records [][]string, expectedCols int, opts *FuzzyImportOptions) [][]string {
	// The parser owns the records, so compact their headers in place.
	normalized := records[:0]

	for _, record := range records {
		// Pad short records
		if len(record) < expectedCols {
			padded := make([]string, expectedCols)
			copy(padded, record)
			normalized = append(normalized, padded)
		} else if len(record) > expectedCols {
			// Truncate long records or skip
			if opts.SkipInvalidRows {
				// Try to merge extra fields into the last column
				merged := make([]string, expectedCols)
				copy(merged, record[:expectedCols-1])
				merged[expectedCols-1] = strings.Join(record[expectedCols-1:], " ")
				normalized = append(normalized, merged)
			}
		} else {
			normalized = append(normalized, record)
		}
	}

	clear(records[len(normalized):])
	return normalized
}

// Read each cell as needed so JSON inference does not retain a second,
// stringified copy of the input alongside the decoded records.
func fuzzyPrepareColumnTypes(numRows, numCols int, opts *FuzzyImportOptions, cell func(row, col int) string) []storage.ColType {
	types := make([]storage.ColType, numCols)
	if opts.ImportOptions != nil && !opts.TypeInference {
		for i := range types {
			types[i] = storage.TextType
		}
		return types
	}

	nulls := fuzzyNullMatcher(opts)

	for colIdx := 0; colIdx < numCols; colIdx++ {
		typeVotes := make(map[storage.ColType]int)
		totalValues := 0

		for row := range numRows {
			value := strings.TrimSpace(cell(row, colIdx))
			if value == "" || nulls.contains(value) {
				continue
			}

			totalValues++
			detectedType := fuzzyDetectType(value, opts)
			typeVotes[detectedType]++
			// More than 20% TEXT makes an 80% majority for any other
			// type impossible, even if every remaining row agrees.
			if opts.AllowMixedTypes && detectedType == storage.TextType && typeVotes[detectedType] > numRows/5 {
				break
			}
		}

		// Determine the dominant type
		if totalValues == 0 {
			types[colIdx] = storage.TextType
			continue
		}

		// Find type with most votes
		maxVotes := 0
		var dominantType storage.ColType
		for typ, votes := range typeVotes {
			if votes > maxVotes {
				maxVotes = votes
				dominantType = typ
			}
		}

		// If type consistency is low and mixed types are allowed, use TEXT
		consistency := float64(maxVotes) / float64(totalValues)
		if consistency < 0.8 && opts.AllowMixedTypes {
			types[colIdx] = storage.TextType
		} else {
			types[colIdx] = dominantType
		}
	}

	return types
}

// fuzzyDetectType detects type with lenient parsing
//
//nolint:gocyclo // Fuzzy type detection tries many relaxed heuristics.
func fuzzyDetectType(value string, opts *FuzzyImportOptions) storage.ColType {
	value = strings.TrimSpace(value)

	// Remove common thousand separators
	cleanValue := strings.ReplaceAll(value, ",", "")
	cleanValue = strings.ReplaceAll(cleanValue, " ", "")

	// Try boolean
	lower := strings.ToLower(value)
	if lower == "true" || lower == "false" || lower == "yes" || lower == "no" ||
		lower == "t" || lower == "f" || lower == "y" || lower == "n" ||
		value == "1" || value == "0" {
		return storage.BoolType
	}

	// Try integer
	if isIntLike(cleanValue) {
		return storage.IntType
	}

	// Try float
	if isFloatLike(cleanValue) {
		return storage.Float64Type
	}

	// Try to detect JSON
	if opts.FuzzyJSON && (strings.HasPrefix(value, "{") || strings.HasPrefix(value, "[")) {
		var js interface{}
		if err := json.Unmarshal([]byte(value), &js); err == nil {
			return storage.JsonType
		}
	}

	// Default to text
	return storage.TextType
}

func fuzzyNullMatcher(opts *FuzzyImportOptions) nullMatcher {
	if opts.ImportOptions == nil {
		return nullMatcher{}
	}
	return newNullMatcher(opts.NullLiterals)
}

// fuzzyConvertValue converts a string value to the target type with lenient parsing
//
//nolint:gocyclo // Conversion supports diverse coercion fallbacks for malformed data.
func fuzzyConvertValue(value string, targetType storage.ColType, opts *FuzzyImportOptions, nulls nullMatcher) (interface{}, error) {
	value = strings.TrimSpace(value)

	// Check for null
	if value == "" || nulls.contains(value) {
		return nil, nil
	}

	switch targetType {
	case storage.IntType:
		// Remove common formatting
		cleanValue := removeNonNumeric(value, false)
		if cleanValue == "" {
			return nil, fmt.Errorf("invalid integer: %s", value)
		}
		i, err := strconv.ParseInt(cleanValue, 10, 64)
		if err != nil {
			// Try parsing as float and converting
			if f, err2 := strconv.ParseFloat(cleanValue, 64); err2 == nil {
				return int(f), nil
			}
			return nil, fmt.Errorf("invalid integer: %s", value)
		}
		// Return int instead of int64 for compatibility with SQL literals
		return int(i), nil

	case storage.Float64Type, storage.FloatType:
		cleanValue := removeNonNumeric(value, true)
		if cleanValue == "" {
			return nil, fmt.Errorf("invalid float: %s", value)
		}
		f, err := strconv.ParseFloat(cleanValue, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid float: %s", value)
		}
		return f, nil

	case storage.BoolType:
		lower := strings.ToLower(value)
		switch lower {
		case "true", "yes", "y", "t", "1", "on":
			return true, nil
		case "false", "no", "n", "f", "0", "off":
			return false, nil
		default:
			return nil, fmt.Errorf("invalid boolean: %s", value)
		}

	case storage.JsonType:
		var result interface{}
		if err := json.Unmarshal([]byte(value), &result); err != nil {
			if opts.FuzzyJSON {
				// Try to fix common JSON issues
				fixed := fixCommonJSONIssues(value)
				if err2 := json.Unmarshal([]byte(fixed), &result); err2 == nil {
					return result, nil
				}
			}
			return nil, fmt.Errorf("invalid JSON: %s", value)
		}
		return result, nil

	default:
		return value, nil
	}
}

// removeNonNumeric removes non-numeric characters but keeps signs and decimals.
// Clean ASCII numbers reuse their input; other values retain lenient filtering.
func removeNonNumeric(s string, allowDecimal bool) string {
	hasDecimal := false
	plain := true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			continue
		}
		if i == 0 && (c == '-' || c == '+') {
			continue
		}
		if allowDecimal && c == '.' && !hasDecimal {
			hasDecimal = true
			continue
		}
		plain = false
		break
	}
	if plain {
		return s
	}

	var result strings.Builder
	hasDecimal = false
	hasSign := false

	for _, r := range s {
		if unicode.IsDigit(r) {
			result.WriteRune(r)
		} else if !hasSign && (r == '-' || r == '+') && result.Len() == 0 {
			result.WriteRune(r)
			hasSign = true
		} else if allowDecimal && !hasDecimal && (r == '.' || r == ',') {
			result.WriteRune('.')
			hasDecimal = true
		}
	}

	return result.String()
}

// fixCommonJSONIssues attempts to fix common JSON formatting issues
func fixCommonJSONIssues(s string) string {
	// Replace single quotes with double quotes
	s = strings.ReplaceAll(s, "'", "\"")

	// Fix unquoted keys (simple cases)
	s = unquotedJSONKeyPattern.ReplaceAllString(s, `$1"$2":`)

	return s
}

// fuzzyParseJSONInput parses the input as a JSON array, single object,
// or newline-delimited JSON, applying fuzzy fixes when enabled.
//
//nolint:gocyclo // Fuzzy JSON import applies numerous fallback parsing strategies.
func fuzzyParseJSONInput(data []byte, opts *FuzzyImportOptions) ([]map[string]interface{}, error) {
	if hasJSONLinesPrefix(data) {
		records, err := parseLineDelimitedJSON(data, opts)
		if err != nil {
			return nil, fmt.Errorf("failed to parse JSON: %v", err)
		}
		return records, nil
	}
	var records []map[string]interface{}
	if err := json.Unmarshal(data, &records); err == nil {
		return records, nil
	}
	var single map[string]interface{}
	if err := json.Unmarshal(data, &single); err == nil {
		return []map[string]interface{}{single}, nil
	}
	if opts.FuzzyJSON {
		// Valid JSON must be parsed before applying the heuristic repair: its
		// substitutions can otherwise alter apostrophes and key-like text
		// inside perfectly valid string values. Try a whole-document repair
		// only for malformed arrays or objects, then fall back to parsing
		// JSONL one line at a time so valid records are never rewritten.
		fixed := []byte(fixCommonJSONIssues(string(data)))
		if err := json.Unmarshal(fixed, &records); err == nil {
			return records, nil
		}
		if err := json.Unmarshal(fixed, &single); err == nil {
			return []map[string]interface{}{single}, nil
		}
	}
	recs, err := parseLineDelimitedJSON(data, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to parse JSON: %v", err)
	}
	return recs, nil
}

// A complete object on the first nonblank line followed by more content cannot
// be one JSON document. Pretty-printed documents retain whole-document parsing.
func hasJSONLinesPrefix(data []byte) bool {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || data[0] != '{' {
		return false
	}
	end := bytes.IndexAny(data, "\r\n")
	return end >= 0 && json.Valid(bytes.TrimSpace(data[:end]))
}

// fuzzyJSONColumnNames extracts all unique keys from a slice of records.
func fuzzyJSONColumnNames(records []map[string]interface{}) []string {
	columnSet := make(map[string]bool)
	for _, record := range records {
		for key := range record {
			columnSet[key] = true
		}
	}
	names := make([]string, 0, len(columnSet))
	for name := range columnSet {
		names = append(names, name)
	}
	return names
}

// fuzzyCoerceJSONValue converts a JSON-unmarshalled value to the target storage type.
func fuzzyCoerceJSONValue(v interface{}, colType storage.ColType) interface{} {
	switch colType {
	case storage.IntType:
		if n, ok := v.(float64); ok {
			return int(n)
		}
		return v
	case storage.Float64Type, storage.FloatType:
		if n, ok := v.(float64); ok {
			return n
		}
		return v
	case storage.BoolType:
		return v
	default:
		switch vv := v.(type) {
		case map[string]interface{}, []interface{}:
			if b, err := json.Marshal(vv); err == nil {
				return string(b)
			}
			return fmt.Sprint(v)
		default:
			return v
		}
	}
}

// FuzzyImportJSON imports JSON after applying the configured recovery rules.
func FuzzyImportJSON(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	src io.Reader,
	opts *FuzzyImportOptions,
) (*ImportResult, error) {
	if opts == nil {
		opts = &FuzzyImportOptions{
			ImportOptions: &ImportOptions{},
		}
	}
	applyFuzzyDefaults(opts)
	if opts.ImportOptions == nil {
		opts.ImportOptions = &ImportOptions{}
	}

	data, err := io.ReadAll(limitInput(ctx, src, opts.ImportOptions))
	if err != nil {
		return nil, err
	}

	records, err := fuzzyParseJSONInput(data, opts)
	if err != nil {
		return nil, err
	}

	if len(records) == 0 {
		return &ImportResult{}, nil
	}

	columnNames := fuzzyJSONColumnNames(records)
	numCols := len(columnNames)
	colTypes := fuzzyPrepareColumnTypes(len(records), numCols, opts, func(row, col int) string {
		switch v := records[row][columnNames[col]].(type) {
		case nil:
			return ""
		case string:
			return v
		case float64:
			return strconv.FormatFloat(v, 'g', -1, 64)
		case bool:
			return strconv.FormatBool(v)
		default:
			return fmt.Sprint(v)
		}
	})

	columns := make([]storage.Column, numCols)
	for i, name := range columnNames {
		columns[i] = storage.Column{Name: name, Type: colTypes[i]}
	}

	result := &ImportResult{
		ColumnNames: columnNames,
		ColumnTypes: colTypes,
		Errors:      make([]string, 0),
	}

	if opts.CreateTable {
		table := storage.NewTable(tableName, columns, false)
		if err := db.Put(tenant, table); err != nil {
			return nil, err
		}
	}

	if err := db.CheckTableWrite(tenant, tableName, true); err != nil {
		return nil, err
	}
	table, err := db.Get(tenant, tableName)
	if err != nil {
		return nil, err
	}

	table.Rows = slices.Grow(table.Rows, len(records))
	for _, record := range records {
		row := make([]interface{}, numCols)
		for i, colName := range columnNames {
			v, exists := record[colName]
			if !exists {
				continue
			}
			row[i] = fuzzyCoerceJSONValue(v, colTypes[i])
		}
		table.Rows = append(table.Rows, row)
		result.RowsInserted++
	}

	return result, nil
}

// parseLineDelimitedJSON parses newline-delimited JSON (NDJSON)
func parseLineDelimitedJSON(data []byte, opts *FuzzyImportOptions) ([]map[string]interface{}, error) {
	var records []map[string]interface{}

	// Accept CRLF and legacy CR-only line endings as well as LF. Raw line
	// breaks are invalid inside JSON strings; escaped breaks are unchanged.
	if bytes.Contains(data, []byte("\r\n")) {
		data = bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
	}
	if bytes.IndexByte(data, '\r') >= 0 {
		data = bytes.ReplaceAll(data, []byte("\r"), []byte("\n"))
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	if opts.ImportOptions != nil && opts.MaxRecordBytes > 0 {
		initialBuffer := opts.MaxRecordBytes
		if initialBuffer > 64*1024 {
			initialBuffer = 64 * 1024
		}
		scanner.Buffer(make([]byte, initialBuffer), opts.MaxRecordBytes)
	}
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}

		var record map[string]interface{}
		err := json.Unmarshal(line, &record)
		if err != nil {
			if opts.FuzzyJSON {
				fixed := fixCommonJSONIssues(string(line))
				if err2 := json.Unmarshal([]byte(fixed), &record); err2 == nil {
					records = append(records, record)
					continue
				}
			}
			// Skip invalid lines in fuzzy mode
			if opts.SkipInvalidRows {
				continue
			}
			return nil, fmt.Errorf("invalid JSON on line %d: %v", lineNum, err)
		}
		records = append(records, record)
	}

	return records, scanner.Err()
}
