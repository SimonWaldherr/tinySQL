//go:build !tinygo && !tinygo.wasm && !baremetal

package engine

import (
	"context"
	"hash/maphash"
	"math"
)

// Store the last row in each chain and a hash fingerprint. The row provides
// the text for exact equality and the link to update on the next match.
// Row positions are one-based so zero marks the end of a chain.
type textGroupSlot struct {
	tail, fingerprint uint16
}

type textGroupSlots []textGroupSlot

func (slots textGroupSlots) find(rows [][]any, col int, key string, hash uint64) int {
	mask := len(slots) - 1
	fingerprint := uint16(hash >> 48)
	for i := int(hash) & mask; ; i = (i + 1) & mask {
		slot := slots[i]
		if slot.tail == 0 || (slot.fingerprint == fingerprint && rows[slot.tail-1][col].(string) == key) {
			return i
		}
	}
}

func (slots textGroupSlots) grow(ctx context.Context, rows [][]any, col int, seed maphash.Seed) (textGroupSlots, error) {
	newSlots := make(textGroupSlots, 2*len(slots))
	mask := len(newSlots) - 1
	for i, slot := range slots {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		if slot.tail == 0 {
			continue
		}
		key := rows[slot.tail-1][col].(string)
		position := int(maphash.String(seed, key)) & mask
		for newSlots[position].tail != 0 {
			position = (position + 1) & mask
		}
		newSlots[position] = slot
	}
	return newSlots, nil
}

func executeTextGroupPage(env ExecEnv, plan *simpleAggregatePlan, source *simpleSelectPlan, groupCol int) (*ResultSet, bool, error) {
	rows := plan.table.Rows
	if len(rows) > math.MaxUint16 {
		return nil, false, nil
	}
	start := 0
	if plan.offset != nil {
		start = max(0, *plan.offset)
	}
	keep := boundedLimitRows(plan.limit, plan.offset, len(rows))
	if keep > len(rows)/2 {
		return nil, false, nil
	}
	requiredCols := groupCol + 1
	for _, projection := range plan.projs {
		// Group chains preserve order within each group. Evaluating a whole
		// group can reorder expressions across groups, so use direct reads.
		if projection.filter != nil {
			return nil, false, nil
		}
		switch projection.kind {
		case aggGroupCol:
			continue
		case aggCount:
			if projection.arg == nil {
				continue
			}
		case aggSum, aggAvg, aggMin, aggMax:
		default:
			return nil, false, nil
		}
		if projection.argColumn == 0 {
			return nil, false, nil
		}
		requiredCols = max(requiredCols, projection.argColumn)
	}
	minGroups := max(16, 2*keep, len(rows)/8)
	if enough, err := sampleTextGroups(env.ctx, rows, groupCol, minGroups); err != nil || !enough {
		return nil, err != nil, err
	}

	firstRows, next, err := linkTextGroupRows(env.ctx, rows, groupCol, requiredCols, minGroups)
	if err != nil || len(firstRows) < minGroups {
		return nil, err != nil, err
	}
	var positions []int
	if start >= keep-start {
		positions = aggregateOrderProjections(plan)
		if rank, ok := planTextGroupPageProjections(plan.projs, positions); ok {
			linked := linkedTextGroupRows{rows: rows, next: next, groupCol: groupCol}
			result, err := executeTextGroupPageProjections(env, plan, source, linked, firstRows, rank, start, keep)
			return result, true, err
		}
	}

	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/AGGREGATE", "bounded page over linked text groups")
		defer scanPhase.finish(-1)
	}
	if positions == nil {
		positions = aggregateOrderProjections(plan)
	}
	top := aggregatePageHeap{orderBy: plan.orderBy, entries: make([]*aggregatePageEntry, 0, keep)}
	var entries aggregatePageEntries
	arena := newAggregateStateArena(plan.projs, 1)
	var candidate *aggregatePageEntry
	accumulated := 0
	for _, first := range firstRows {
		if candidate == nil {
			candidate = entries.next(len(positions), keep+1-len(top.entries))
			candidate.state = arena.next()
		} else {
			candidate.state.reset()
		}
		state := candidate.state
		state.groupValues()[0] = rows[first-1][groupCol]
		for link := first; link != 0; link = next[link-1] {
			if accumulated&63 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return nil, true, err
				}
			}
			if err := accumulateSimpleAggregateState(env, source, rows[link-1], state, plan.projs); err != nil {
				return nil, true, err
			}
			accumulated++
		}
		candidate.position = int(first) - 1
		for i, projection := range positions {
			candidate.keys[i] = aggregatePageKey(state, plan.projs, projection)
		}
		candidate = top.retain(candidate, keep)
	}
	scanPhase.finish(int64(len(firstRows)))
	return projectBoundedGroupPage(env, plan, &top, keep-start, keep, false), true, nil
}

func sampleTextGroups(ctx context.Context, rows [][]any, col, minGroups int) (bool, error) {
	// Each occupied bucket represents a distinct key. Collisions can only
	// make the sample underestimate cardinality. Require the full group
	// threshold before allocating links so sparse inputs can exit here.
	const firstSamples = 257
	samples := min(len(rows), max(firstSamples, 2*minGroups+1))
	seed := maphash.MakeSeed()
	var occupied [512]uint64
	var sawNull bool
	distinct := 0
	for i := range samples {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return false, err
			}
		}
		if i == firstSamples && distinct < firstSamples/2 {
			return false, nil
		}
		// Both row positions and sample counts fit within 16 bits.
		row := rows[uint32(i)*uint32(len(rows))/uint32(samples)]
		if col >= len(row) {
			return false, nil
		}
		switch key := row[col].(type) {
		case string:
			bucket := maphash.String(seed, key) % (uint64(len(occupied)) * 64)
			word, bit := &occupied[bucket/64], uint64(1)<<(bucket%64)
			if *word&bit != 0 {
				continue
			}
			*word |= bit
		case nil:
			if sawNull {
				continue
			}
			sawNull = true
		default:
			return false, nil
		}
		distinct++
		if distinct == minGroups {
			return true, nil
		}
	}
	return false, nil
}

func linkTextGroupRows(ctx context.Context, rows [][]any, col, requiredCols, minGroups int) ([]uint16, []uint16, error) {
	// Reserve at least two slots per group in the sampled lower bound.
	// A power-of-two capacity lets a mask wrap probes around the table.
	capacity := 8
	for capacity < 2*minGroups {
		capacity *= 2
	}
	byText := make(textGroupSlots, capacity)
	seed := maphash.MakeSeed()
	firstRows := make([]uint16, 0, min(len(rows), 2*minGroups))
	next := make([]uint16, len(rows))
	var nullTail uint16
	for i, row := range rows {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, nil, err
			}
		}
		if len(row) < requiredCols {
			return nil, nil, nil
		}
		position := uint16(i + 1)
		var tail uint16
		switch key := row[col].(type) {
		case string:
			hash := maphash.String(seed, key)
			slot := byText.find(rows, col, key, hash)
			tail = byText[slot].tail
			if tail == 0 && len(firstRows) >= len(byText)-len(byText)/4 {
				var err error
				byText, err = byText.grow(ctx, rows, col, seed)
				if err != nil {
					return nil, nil, err
				}
				slot = byText.find(rows, col, key, hash)
			}
			byText[slot] = textGroupSlot{tail: position, fingerprint: uint16(hash >> 48)}
		case nil:
			tail = nullTail
			nullTail = position
		default:
			return nil, nil, nil
		}
		if tail == 0 {
			firstRows = append(firstRows, position)
		} else {
			next[tail-1] = position
		}
	}
	return firstRows, next, nil
}
