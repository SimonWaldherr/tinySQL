package engine

import (
	"context"
	"hash/maphash"
	"math"
)

// Row positions are one-based so zero marks the end of a chain.
type textGroupChain struct {
	first, last uint16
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

	groups, next, err := linkTextGroupRows(env.ctx, rows, groupCol, requiredCols, minGroups)
	if err != nil || len(groups) < minGroups {
		return nil, err != nil, err
	}

	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/AGGREGATE", "bounded page over linked text groups")
		defer scanPhase.finish(-1)
	}
	positions := aggregateOrderProjections(plan)
	top := aggregatePageHeap{orderBy: plan.orderBy, entries: make([]*aggregatePageEntry, 0, keep)}
	var entries aggregatePageEntries
	arena := newAggregateStateArena(plan.projs, 1)
	var candidate *aggregatePageEntry
	accumulated := 0
	for _, group := range groups {
		if candidate == nil {
			candidate = entries.next(len(positions), keep+1-len(top.entries))
			candidate.state = arena.next()
		} else {
			candidate.state.reset()
		}
		state := candidate.state
		state.groupValues()[0] = rows[group.first-1][groupCol]
		for link := group.first; link != 0; link = next[link-1] {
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
		candidate.position = int(group.first) - 1
		for i, projection := range positions {
			candidate.keys[i] = aggregatePageKey(state, plan.projs, projection)
		}
		candidate = top.retain(candidate, keep)
	}
	scanPhase.finish(int64(len(groups)))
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

func linkTextGroupRows(ctx context.Context, rows [][]any, col, requiredCols, minGroups int) ([]textGroupChain, []uint16, error) {
	byText := make(map[string]uint16, minGroups)
	groups := make([]textGroupChain, 0, minGroups)
	next := make([]uint16, len(rows))
	var nullGroup uint16
	for i, row := range rows {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, nil, err
			}
		}
		if len(row) < requiredCols {
			return nil, nil, nil
		}
		var group uint16
		switch key := row[col].(type) {
		case string:
			group = byText[key]
			if group == 0 {
				byText[key] = uint16(len(groups) + 1)
			}
		case nil:
			group = nullGroup
			if group == 0 {
				nullGroup = uint16(len(groups) + 1)
			}
		default:
			return nil, nil, nil
		}
		position := uint16(i + 1)
		if group == 0 {
			groups = append(groups, textGroupChain{first: position, last: position})
		} else {
			chain := &groups[group-1]
			next[chain.last-1] = position
			chain.last = position
		}
	}
	return groups, next, nil
}
