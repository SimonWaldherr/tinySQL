package engine

import (
	"cmp"
	"fmt"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"
)

func TestTextOrderingOnMixedScalarKeys(t *testing.T) {
	// Numbers sort before text. Numeric-looking strings still sort as text.
	values := []any{
		0, int64(1), 1.5, math.NaN(), big.NewRat(1, 3),
		"", "\x00", "10", "2", "A", "a", "a\x00", "aa", "ab", "b",
		strings.Repeat("prefix", 100) + "a", strings.Repeat("prefix", 100) + "b",
		"ä", "日本語", "\xff", []byte("a"), true, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), nil,
	}
	for _, desc := range []bool{false, true} {
		for i, left := range values {
			for j, right := range values {
				_, leftText := left.(string)
				_, rightText := right.(string)
				if !leftText && !rightText {
					continue
				}
				want := cmp.Compare(i, j)
				if desc && left != nil && right != nil {
					want = -want
				}
				if got := compareOrderedValue(left, right, desc); got != want {
					t.Fatalf("compareOrderedValue(%#v, %#v, %v) = %d, want %d", left, right, desc, got, want)
				}
			}
		}
	}
}

func BenchmarkOrderTextComparison(b *testing.B) {
	for _, prefix := range []string{"", strings.Repeat("shared-prefix-", 32)} {
		b.Run(fmt.Sprintf("prefix=%d", len(prefix)), func(b *testing.B) {
			values := []any{prefix + "a", prefix + "b", prefix + "c", prefix + "a"}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if got := compareOrderedValue(values[i%4], values[(i+1)%4], false); got < -1 || got > 1 {
					b.Fatal(got)
				}
			}
		})
	}
}
