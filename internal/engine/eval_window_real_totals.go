package engine

import (
	"context"
	"math"
	"math/bits"
)

type windowRealTotals struct {
	values    []float64 // NaN marks SQL NULL. Non-finite inputs use the evaluator.
	prefix    []int64
	counts    []int // only exact prefixes with NULLs need a non-NULL count per row
	unit      int
	lastStart int
	lastEnd   int
	lastSum   float64
	lastCount int
}

func (t *windowRealTotals) result(ctx context.Context, start, end int, function string) (any, error) {
	sum, count, err := t.frame(ctx, start, end)
	if err != nil {
		return nil, err
	}
	if count == 0 {
		if function == "MOVING_SUM" {
			return 0, nil
		}
		return nil, nil
	}
	if function == "AVG" || function == "MOVING_AVG" {
		return sum / float64(count), nil
	}
	return sum, nil
}

// valueAt reads a fixed partition. The first pass selects the representation
// so exact prefixes and rounded frames each allocate only their own storage.
func buildWindowRealTotals(ctx context.Context, size int, valueAt func(int) (any, bool)) (*windowRealTotals, error) {
	var hasValue, hasNull bool
	unit := 1024
	var magnitude float64
	for i := range size {
		if i&63 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		value, found := valueAt(i)
		if !found {
			return nil, nil
		}
		if value == nil {
			hasNull = true
			continue
		}
		real, ok := value.(float64)
		if !ok || math.IsNaN(real) || math.IsInf(real, 0) {
			return nil, nil
		}
		hasValue = true
		magnitude += math.Abs(real)
		if real != 0 {
			unit = min(unit, exactBinaryUnit(real))
		}
	}
	if !hasValue {
		return nil, nil
	}
	if unit == 1024 {
		unit = 0
	}
	// This estimate only rejects expensive candidates. The integer check
	// below proves that all partial sums, in any frame, fit exactly in a REAL.
	if !math.IsInf(magnitude, 0) && math.Ldexp(magnitude, -unit) <= 1<<53 {
		totals, err := buildExactRealPrefix(ctx, size, valueAt, unit, hasNull)
		if totals != nil || err != nil {
			return totals, err
		}
	}
	values := make([]float64, size)
	for i := range values {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		value, _ := valueAt(i)
		if value == nil {
			values[i] = math.NaN()
		} else {
			values[i] = value.(float64)
		}
	}
	return &windowRealTotals{values: values, lastStart: -1}, nil
}

// exactBinaryUnit is the exponent of the least significant set bit of a
// finite, nonzero REAL, including subnormal values.
func exactBinaryUnit(value float64) int {
	const implicitBit = uint64(1) << 52
	word := math.Float64bits(value)
	exponent := int(word>>52) & 0x7ff
	significand := word & (implicitBit - 1)
	if exponent != 0 {
		significand |= implicitBit
	}
	return max(exponent, 1) - 1075 + bits.TrailingZeros64(significand)
}

func buildExactRealPrefix(ctx context.Context, size int, valueAt func(int) (any, bool), unit int, hasNull bool) (*windowRealTotals, error) {
	prefix := make([]int64, size+1)
	var counts []int
	if hasNull {
		counts = make([]int, size+1)
	}
	var magnitude, total int64
	count := 0
	for i := range size {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		if value, _ := valueAt(i); value != nil {
			scaled := math.Ldexp(value.(float64), -unit)
			if math.Abs(scaled) > float64(1<<53-magnitude) {
				return nil, nil
			}
			number := int64(scaled)
			magnitude += max(number, -number)
			total += number
			count++
		}
		prefix[i+1] = total
		if hasNull {
			counts[i+1] = count
		}
	}
	if math.IsInf(math.Ldexp(float64(magnitude), unit), 0) {
		return nil, nil
	}
	return &windowRealTotals{prefix: prefix, counts: counts, unit: unit}, nil
}

func (t *windowRealTotals) frame(ctx context.Context, start, end int) (float64, int, error) {
	if t.prefix != nil {
		count := end - start
		if t.counts != nil {
			count = t.counts[end] - t.counts[start]
		}
		return math.Ldexp(float64(t.prefix[end]-t.prefix[start]), t.unit), count, nil
	}
	if start == t.lastStart && end == t.lastEnd {
		return t.lastSum, t.lastCount, nil
	}
	// Re-sum in frame order when subtracting prefix totals could change
	// rounding. A typed column avoids evaluating the same expression again.
	var sum float64
	count := 0
	for i, value := range t.values[start:end] {
		if i&63 == 0 {
			if err := checkCtx(ctx); err != nil {
				return 0, 0, err
			}
		}
		if !math.IsNaN(value) {
			sum += value
			count++
		}
	}
	t.lastStart, t.lastEnd, t.lastSum, t.lastCount = start, end, sum, count
	return sum, count, nil
}
