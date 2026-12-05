package engine

import (
	"context"
	"strings"
)

// Use prefix totals for wide frames over direct columns. Expressions and
// filters keep their normal evaluation order, including errors and effects.
func cachedWindowTotal(env ExecEnv, entry *windowPartitionEntry, rows []Row, start, end int, function string, arg Expr) (any, bool, error) {
	ref, ok := arg.(*VarRef)
	if !ok || entry == nil || env.triggerRow != nil || start < 0 || end > len(rows) || end-start < 64 {
		return nil, false, nil
	}
	name := ref.Lower
	if name == "" {
		name = strings.ToLower(ref.Name)
	}
	switch function {
	case "COUNT":
		prefix, err := windowCountPrefix(env.ctx, entry, rows, name)
		if prefix == nil || err != nil {
			return nil, false, err
		}
		return prefix[end] - prefix[start], true, nil
	case "SUM", "AVG", "MOVING_SUM", "MOVING_AVG":
		column, found := entry.numericTotals[name]
		if !found {
			var err error
			column, err = cacheWindowNumericColumn(env.ctx, entry, rows, name)
			if err != nil {
				return nil, false, err
			}
		}
		if column.integer == nil && column.real == nil {
			return nil, false, nil
		}
		value, err := column.result(env.ctx, start, end, function)
		return value, true, err
	}
	return nil, false, nil
}

func windowCountPrefix(ctx context.Context, entry *windowPartitionEntry, rows []Row, name string) ([]int, error) {
	if prefix, found := entry.countPrefixes[name]; found {
		return prefix, nil
	}
	prefix := make([]int, len(rows)+1)
	for i, row := range rows {
		if i&63 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		value, found := getValLower(row, name)
		if !found {
			prefix = nil
			break
		}
		prefix[i+1] = prefix[i]
		if value != nil {
			prefix[i+1]++
		}
	}
	if entry.countPrefixes == nil {
		entry.countPrefixes = make(map[string][]int)
	}
	entry.countPrefixes[name] = prefix
	return prefix, nil
}

type windowIntegerTotal struct {
	sum   int64
	count int
}

type windowNumericTotals struct {
	integer []windowIntegerTotal
	real    *windowRealTotals
}

func cacheWindowNumericColumn(ctx context.Context, entry *windowPartitionEntry, rows []Row, name string) (windowNumericTotals, error) {
	column, err := buildWindowNumericTotals(ctx, len(rows), func(i int) (any, bool) {
		return getValLower(rows[i], name)
	})
	if err != nil {
		return windowNumericTotals{}, err
	}
	if entry.numericTotals == nil {
		entry.numericTotals = make(map[string]windowNumericTotals)
	}
	entry.numericTotals[name] = column
	return column, nil
}

func (t windowNumericTotals) result(ctx context.Context, start, end int, function string) (any, error) {
	if t.real != nil {
		return t.real.result(ctx, start, end, function)
	}
	a, b := t.integer[start], t.integer[end]
	total, count := b.sum-a.sum, b.count-a.count
	if function == "MOVING_SUM" {
		return intResult(total), nil
	}
	if count == 0 {
		return nil, nil
	}
	if function == "SUM" {
		return intResult(total), nil
	}
	return float64(total) / float64(count), nil
}

func buildWindowNumericTotals(ctx context.Context, size int, valueAt func(int) (any, bool)) (windowNumericTotals, error) {
	integer, err := buildWindowIntegerPrefix(ctx, size, valueAt)
	if integer != nil || err != nil {
		return windowNumericTotals{integer: integer}, err
	}
	real, err := buildWindowRealTotals(ctx, size, valueAt)
	return windowNumericTotals{real: real}, err
}

func buildWindowIntegerPrefix(ctx context.Context, size int, valueAt func(int) (any, bool)) ([]windowIntegerTotal, error) {
	var prefix []windowIntegerTotal
	var positive, negative int64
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
		var number int64
		if value != nil {
			var ok bool
			number, ok = integerOperand(value)
			if !ok {
				// Floating point, DECIMAL and other values retain the scalar
				// evaluator's summation and type promotion.
				return nil, nil
			}
			// If each sign fits on its own, so does every intermediate
			// total in every frame. Otherwise a scalar sum can promote to REAL.
			if number < 0 {
				negative, ok = addInt64(negative, number)
			} else {
				positive, ok = addInt64(positive, number)
			}
			if !ok {
				return nil, nil
			}
		}
		if prefix == nil && value != nil {
			prefix = make([]windowIntegerTotal, size+1)
		}
		if prefix == nil {
			continue
		}
		total := prefix[i]
		if value != nil {
			total.sum += number
			total.count++
		}
		prefix[i+1] = total
	}
	if prefix == nil {
		prefix = make([]windowIntegerTotal, size+1)
	}
	return prefix, nil
}
