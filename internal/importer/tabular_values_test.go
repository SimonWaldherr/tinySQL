package importer

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

func TestPreparedNullMatcherPreservesLowercaseSemantics(t *testing.T) {
	for _, literals := range [][]string{nil, {"", " NA ", "i", "k", "σ", "𐐨"}} {
		matcher := newNullMatcher(literals)
		for _, value := range []string{"", " NA\t", "non-null", "İ", "K", "Σ", "ς", "𐐀", string([]byte{0xff})} {
			trimmed := strings.TrimSpace(value)
			key := strings.ToLower(trimmed)
			want := false
			for _, literal := range literals {
				want = want || key == strings.ToLower(strings.TrimSpace(literal))
			}
			if got := matcher.contains(trimmed); got != want {
				t.Errorf("contains(%q, %q) = %t, want %t", value, literals, got, want)
			}
		}
	}
}

func TestScalarImportTextMatchesDefaultFormatting(t *testing.T) {
	for _, value := range []any{
		"  Text ", false, true, int(-1), int64(math.MinInt64), uint64(math.MaxUint64),
		float64(1.0 / 3), 1e30, 1e-20, math.Copysign(0, -1), math.NaN(), math.Inf(1), nil, []any{1, "two"},
	} {
		if got, want := scalarImportText(value), fmt.Sprintf("%v", value); got != want {
			t.Errorf("scalarImportText(%T %v) = %q, want %q", value, value, got, want)
		}
	}
}

func TestTimeInferencePreservesSupportedLayoutPrefixes(t *testing.T) {
	opts := &ImportOptions{}
	applyDefaults(opts)
	custom := []string{"", "January 02", "_2 January", " 2 Jan", "Monochrome", "2006 1 2", "Z07:00", "1:04PM"}
	for _, layout := range append(opts.DateTimeFormats, custom...) {
		for day := 1; day <= 7; day++ {
			value := time.Date(2026, 12, day, 3, 10, 4, 0, time.UTC).Format(layout)
			_, err := time.Parse(layout, value)
			if isTimeLike(value, []string{layout}) != (err == nil) {
				t.Errorf("isTimeLike(%q, %q) disagrees with time.Parse: %v", value, layout, err)
			}
		}
	}
}
