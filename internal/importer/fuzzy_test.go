package importer

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestApplyFuzzyDefaultsAndCleanInput(t *testing.T) {
	opts := &FuzzyImportOptions{}
	applyFuzzyDefaults(opts)
	if opts.MaxSkippedRows == 0 || !opts.SkipInvalidRows {
		t.Fatalf("applyFuzzyDefaults did not set defaults")
	}

	// cleanInputData should remove BOM and normalize line endings
	in := strings.NewReader("\ufeffline1\r\nline2\r")
	out, err := cleanInputData(in, opts)
	if err != nil {
		t.Fatalf("cleanInputData error: %v", err)
	}
	if !strings.Contains(out, "line1\nline2") {
		t.Fatalf("cleanInputData unexpected output: %q", out)
	}
}

func TestTryParseAndNormalize(t *testing.T) {
	opts := &FuzzyImportOptions{}
	data := "a,b\n1,2\n3,4,extra\n"
	recs, score := tryParseWithDelimiter(data, ',', opts)
	if score <= 0 || len(recs) == 0 {
		t.Fatalf("tryParseWithDelimiter failed")
	}

	// normalize: expectedCols 2, third record should have merged extra into last column when SkipInvalidRows true
	opts.SkipInvalidRows = true
	norm := normalizeRecords(recs, 2, opts)
	if len(norm) == 0 || len(norm[0]) != 2 {
		t.Fatalf("normalizeRecords failed")
	}
}

func TestFuzzyTypeAndConvert(t *testing.T) {
	opts := &FuzzyImportOptions{ImportOptions: &ImportOptions{NullLiterals: []string{""}}, FuzzyJSON: true}
	// fuzzyDetectType
	if fuzzyDetectType("true", opts) != storage.BoolType {
		t.Fatalf("fuzzyDetectType bool failed")
	}
	if fuzzyDetectType("123", opts) != storage.IntType {
		t.Fatalf("fuzzyDetectType int failed")
	}
	if fuzzyDetectType("3.14", opts) != storage.Float64Type {
		t.Fatalf("fuzzyDetectType float failed")
	}
	// Single-quoted JSON is not valid JSON; fuzzyDetectType will not fix it here
	if fuzzyDetectType("{'a':1}", opts) != storage.TextType {
		t.Fatalf("fuzzyDetectType json failed")
	}

	// fuzzyConvertValue int
	nulls := fuzzyNullMatcher(opts)
	if v, err := fuzzyConvertValue("42", storage.IntType, opts, nulls); err != nil || v.(int) != 42 {
		t.Fatalf("fuzzyConvertValue int failed: %v %v", v, err)
	}
	// float
	if v, err := fuzzyConvertValue("3.5", storage.Float64Type, opts, nulls); err != nil || v.(float64) != 3.5 {
		t.Fatalf("fuzzyConvertValue float failed: %v %v", v, err)
	}
	// bool
	if v, err := fuzzyConvertValue("yes", storage.BoolType, opts, nulls); err != nil || v.(bool) != true {
		t.Fatalf("fuzzyConvertValue bool failed: %v %v", v, err)
	}
	// json (fixCommonJSONIssues should convert single quotes)
	if v, err := fuzzyConvertValue("{'x':1}", storage.JsonType, opts, nulls); err != nil || v == nil {
		t.Fatalf("fuzzyConvertValue json failed: %v %v", v, err)
	}
}

func TestRemoveNonNumericAndFixJSON(t *testing.T) {
	if removeNonNumeric("$1,234.56", true) != "1.23456" {
		t.Fatalf("removeNonNumeric failed: %q", removeNonNumeric("$1,234.56", true))
	}
	fixed := fixCommonJSONIssues("{a: 'b'}")
	if !strings.Contains(fixed, `"a"`) || strings.Contains(fixed, "'") {
		t.Fatalf("fixCommonJSONIssues failed: %s", fixed)
	}
}

func TestParseLineDelimitedJSON(t *testing.T) {
	opts := &FuzzyImportOptions{ImportOptions: &ImportOptions{}, FuzzyJSON: true, SkipInvalidRows: true}
	data := "{\"id\":1}\n{invalid}\n{\"id\":2}\n"
	recs, err := parseLineDelimitedJSON([]byte(data), opts)
	if err != nil {
		t.Fatalf("parseLineDelimitedJSON error: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("expected 2 parsed records, got %d", len(recs))
	}
}

func TestFuzzyCSVLimitsAndCleanup(t *testing.T) {
	const input = "\ufeffid,name \t\r\n20,Be\xffrlin\t\r21,München  \n22,London \t"
	read := func(ctx context.Context, limit int64) error {
		opts := &FuzzyImportOptions{ImportOptions: &ImportOptions{CreateTable: true, HeaderMode: "present", MaxInputBytes: limit}}
		db := storage.NewDB()
		defer db.Close()
		result, err := FuzzyImportCSV(ctx, db, "default", "cities", strings.NewReader(input), opts)
		if err == nil && result.RowsInserted != 3 {
			t.Fatalf("imported %d rows", result.RowsInserted)
		}
		return err
	}
	cleaned, err := cleanInputData(strings.NewReader(input), &FuzzyImportOptions{RemoveInvalidChars: true})
	if err != nil || cleaned != "id,name\n20,Berlin\n21,München\n22,London" {
		t.Fatalf("cleaned = %q, err = %v", cleaned, err)
	}
	if err := read(t.Context(), int64(len(input))); err != nil {
		t.Fatal(err)
	}
	if err := read(t.Context(), int64(len(input)-1)); !errors.Is(err, ErrInputTooLarge) {
		t.Fatalf("input size error = %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := read(ctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled import error = %v", err)
	}
}

func TestFuzzyJSONInferenceThreshold(t *testing.T) {
	const input = `[{"a":"text","b":"text","c":null},{"a":10,"b":10},{"a":11,"b":11},
		{"a":12,"b":12,"c":true},{"a":13,"b":"other","c":false}]`
	db := storage.NewDB()
	defer db.Close()
	opts := &FuzzyImportOptions{ImportOptions: &ImportOptions{CreateTable: true, TypeInference: true}}
	result, err := FuzzyImportJSON(t.Context(), db, "default", "items", strings.NewReader(input), opts)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]storage.ColType{"a": storage.IntType, "b": storage.TextType, "c": storage.BoolType}
	if len(result.ColumnNames) != len(want) {
		t.Fatalf("columns = %v", result.ColumnNames)
	}
	for i, name := range result.ColumnNames {
		if result.ColumnTypes[i] != want[name] {
			t.Errorf("%s inferred as %v, want %v", name, result.ColumnTypes[i], want[name])
		}
	}
}

func TestNumericDetectionMatchesStrconv(t *testing.T) {
	for _, value := range []string{"", "1", "+2", "-3", ".5", "1e10", "0x1p2", "NaN", "inf", "INFINITY", "-Inf", "x", "1 2", "π", "99a"} {
		_, intErr := strconv.ParseInt(value, 10, 64)
		_, floatErr := strconv.ParseFloat(value, 64)
		if isIntLike(value) != (intErr == nil) || isFloatLike(value) != (floatErr == nil) {
			t.Errorf("numeric detection for %q disagrees with strconv", value)
		}
	}
}
