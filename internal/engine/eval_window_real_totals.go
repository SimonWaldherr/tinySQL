package engine

import (
	"context"
	"math"
	"math/bits"
)

type windowRealTotals struct {
	values    []float64 // NaN marks SQL NULL. Non-finite inputs use the evaluator.
	prefix    []windowIntegerTotal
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

func buildWindowRealTotals(ctx context.Context, rows []Row, name string) (*windowRealTotals, error) {
	var values []float64
	unit := 1024
	var magnitude float64
	for i, row := range rows {
		if i&63 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		value, found := getValLower(row, name)
		if !found {
			return nil, nil
		}
		if value == nil {
			if values != nil {
				values[i] = math.NaN()
			}
			continue
		}
		real, ok := value.(float64)
		if !ok || math.IsNaN(real) || math.IsInf(real, 0) {
			return nil, nil
		}
		if values == nil {
			values = make([]float64, len(rows))
			for j := range i {
				values[j] = math.NaN()
			}
		}
		values[i] = real
		magnitude += math.Abs(real)
		if real != 0 {
			unit = min(unit, exactBinaryUnit(real))
		}
	}
	if values == nil {
		return nil, nil
	}
	if unit == 1024 {
		unit = 0
	}
	totals := &windowRealTotals{values: values, unit: unit, lastStart: -1}
	// This estimate only rejects expensive candidates. The integer check
	// below proves that all partial sums, in any frame, fit exactly in a REAL.
	if !math.IsInf(magnitude, 0) && math.Ldexp(magnitude, -unit) <= 1<<53 {
		prefix, err := buildExactRealPrefix(ctx, values, unit)
		if err != nil {
			return nil, err
		}
		if prefix != nil {
			totals.prefix, totals.values = prefix, nil
		}
	}
	return totals, nil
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

func buildExactRealPrefix(ctx context.Context, values []float64, unit int) ([]windowIntegerTotal, error) {
	prefix := make([]windowIntegerTotal, len(values)+1)
	var magnitude int64
	for i, value := range values {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		total := prefix[i]
		if !math.IsNaN(value) {
			scaled := math.Ldexp(value, -unit)
			if math.Abs(scaled) > float64(1<<53-magnitude) {
				return nil, nil
			}
			number := int64(scaled)
			magnitude += max(number, -number)
			total.sum += number
			total.count++
		}
		prefix[i+1] = total
	}
	if math.IsInf(math.Ldexp(float64(magnitude), unit), 0) {
		return nil, nil
	}
	return prefix, nil
}

func (t *windowRealTotals) frame(ctx context.Context, start, end int) (float64, int, error) {
	if t.prefix != nil {
		a, b := t.prefix[start], t.prefix[end]
		return math.Ldexp(float64(b.sum-a.sum), t.unit), b.count - a.count, nil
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
