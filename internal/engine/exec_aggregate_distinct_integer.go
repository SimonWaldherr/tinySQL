package engine

import (
	"context"
	"math"
	"math/bits"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func executeDenseIntegerDistinctCount(env ExecEnv, plan *simpleAggregatePlan) (*ResultSet, bool, error) {
	proj := plan.projs[0]
	rows := plan.table.Rows
	if len(rows) < aggregateBatchMinRows || plan.having != nil || plan.resultEvals != nil ||
		proj.filter != nil || proj.argColumn == 0 || plan.table.Cols[proj.argColumn-1].Type != storage.IntType {
		return nil, false, nil
	}
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "COUNT DISTINCT", "dense integer bitmap")
	}
	count, used, err := countDenseIntegerValues(env.ctx, rows, proj.argColumn-1)
	if !used || err != nil {
		phase.finish(-1)
		return nil, used || err != nil, err
	}
	phase.finish(1)
	state := newSimpleAggregateState(nil, plan.projs)
	*state.countAt(0) = count
	rs, err := finalizeSimpleAggregateResultSet(env, plan, []*simpleAggregateState{state})
	return rs, true, err
}

func countDenseIntegerValues(ctx context.Context, rows [][]any, col int) (int, bool, error) {
	const witnessBits = 10
	const witnessBuckets = 1 << witnessBits
	const inlineWords = 16
	var witnesses [witnessBuckets / 64]uint64
	maxWidth := min(uint64(len(rows))*2, witnessBuckets*64)
	low, high := int64(math.MaxInt64), int64(math.MinInt64)
	for i, row := range rows {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return 0, false, err
			}
			// A wide span with few keys in the initial rows is unlikely to
			// benefit from a bitmap. Avoid a full prepass for these inputs.
			if i == 256 && high >= low && uint64(high)-uint64(low) >= inlineWords*64 && countDistinctBitmapBits(witnesses[:]) < 16 {
				return 0, false, nil
			}
		}
		if col >= len(row) {
			return 0, false, nil
		}
		raw := row[col]
		if raw == nil {
			continue
		}
		value, ok := distinctIntegerValue(raw)
		if !ok {
			return 0, false, nil
		}
		low, high = min(low, value), max(high, value)
		// With ordered endpoints, unsigned subtraction covers the entire
		// signed range without overflow near MinInt64 or MaxInt64.
		if uint64(high)-uint64(low) >= maxWidth {
			return 0, false, nil
		}
		// Use the high bits of a multiplicative hash to spread integer keys.
		bucket := (uint64(value) * 0x9e3779b97f4a7c15) >> (64 - witnessBits)
		witnesses[bucket/64] |= uint64(1) << (bucket % 64)
	}
	if high < low {
		return 0, true, nil
	}
	width := uint64(high) - uint64(low) + 1
	// Each occupied bucket witnesses at least one distinct integer. Bound
	// the bitmap to eight bytes per witnessed key, including sparse inputs.
	if width > uint64(countDistinctBitmapBits(witnesses[:]))*64 {
		return 0, false, nil
	}

	words := int((width + 63) / 64)
	var small [inlineWords]uint64
	var values []uint64
	if words <= len(small) {
		values = small[:words]
	} else {
		values = make([]uint64, words)
	}
	for i, row := range rows {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return 0, false, err
			}
		}
		if raw := row[col]; raw != nil {
			value, _ := distinctIntegerValue(raw)
			position := uint64(value) - uint64(low)
			values[position/64] |= uint64(1) << (position % 64)
		}
	}
	return countDistinctBitmapBits(values), true, nil
}

func countDistinctBitmapBits(words []uint64) int {
	count := 0
	for _, word := range words {
		count += bits.OnesCount64(word)
	}
	return count
}

func distinctIntegerValue(value any) (int64, bool) {
	switch x := value.(type) {
	case int:
		return int64(x), true
	case int64:
		return x, true
	default:
		return 0, false
	}
}
