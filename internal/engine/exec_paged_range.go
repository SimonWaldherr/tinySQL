package engine

import (
	"fmt"
	"math"
	"slices"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Visit a read-only index in bounded batches. Its physical row IDs restore
// table order, including ties on a separate ORDER BY column. A small LIMIT
// therefore needs only a top-N heap even when the window covers the map.
func planPagedNumericRange(plan *simpleSelectPlan, env ExecEnv, table *storage.Table, s *Select, cols map[string]int) (bool, error) {
	if s.Distinct || len(s.DistinctOn) != 0 || len(s.OrderBy) > 1 || (s.Limit != nil && *s.Limit <= 0) {
		return false, nil
	}
	r, ok := selectRangeIndexWithBounds(table, cols, s.Where, pagedSQLRangeBounds)
	if !ok {
		return false, nil
	}
	template, ok, err := loadSimpleSelectPlanTemplate(table, s, true)
	if err != nil || !ok {
		return ok, err
	}
	if len(template.orderCols) != len(s.OrderBy) {
		return false, nil
	}
	// Only direct projections let us discard unrelated payloads as soon as
	// the filter and ordering key have been evaluated.
	projected := make([]bool, len(table.Cols))
	for _, p := range template.projs {
		if p.colIdx < 0 {
			return false, nil
		}
		projected[p.colIdx] = true
	}
	*plan = *template
	bindSimpleSelectExecution(plan, env)
	plan.table = table
	resetSimplePlanAccess(plan, 0)
	source := pagedSimpleSelectSource{tenant: env.tenant, table: s.From.Table}
	source.setRange(plan, r)
	cursor, ok, err := env.db.OpenPagedIndexRangeCursor(source.tenant, source.table, source.indexName, source.startKey, source.endKey)
	if !ok || err != nil {
		return ok, err
	}
	if source.next != nil {
		cursor.FilterNextComponent(source.prefixBytes, *source.next)
	}
	backend, ok := env.db.Backend().(*storage.PagedIndexBackend)
	if !ok {
		return false, nil
	}
	keep := boundedLimitRows(plan.limit, plan.offset, math.MaxInt)
	top := orderedRawRowHeap{plan: plan}
	// Read more IDs than rows per batch. A long posting then needs fewer
	// index descents, while only one small batch of BLOBs is live at a time.
	var batch [1024]int64
	for !cursor.Done() {
		if err := checkCtx(env.ctx); err != nil {
			return true, err
		}
		ids, err := cursor.NextRowIDs(batch[:])
		if err != nil {
			return true, err
		}
		// Adjacent locators can share a leaf even if indexed coordinates
		// and physical insertion order are unrelated.
		slices.Sort(ids)
		for chunk := range slices.Chunk(ids, pagedResultStreamBatchRows) {
			// Without ORDER BY the heap ranks only physical positions.
			// Later IDs in this sorted batch cannot displace an earlier page.
			if len(plan.orderCols) == 0 && len(top.items) == keep && chunk[0] > int64(top.items[0].idx) {
				break
			}
			rows, err := backend.ReadTableRows(env.ctx, source.tenant, source.table, chunk)
			if err != nil {
				return true, err
			}
			if err := top.addPagedRows(chunk, rows, projected, keep); err != nil {
				return true, err
			}
		}
	}
	slices.SortFunc(top.items, func(a, b orderedRawRow) int { return compareOrderedRawRows(plan, &a, &b) })
	if plan.offset != nil {
		top.items = top.items[min(max(*plan.offset, 0), len(top.items)):]
		plan.offset = nil
	}
	plan.rows = make([][]any, len(top.items))
	for i := range top.items {
		plan.rows[i] = top.items[i].raw
	}
	plan.orderedIndexPage = len(plan.orderBy) != 0
	plan.filterFullyCovered = true
	plan.estimatedRows = len(plan.rows)
	return true, nil
}

func (top *orderedRawRowHeap) addPagedRows(ids []int64, rows [][]any, projected []bool, keep int) error {
	plan := top.plan
	for i, raw := range rows {
		if ids[i] < 0 || ids[i] > math.MaxInt || len(raw) != len(projected) {
			return fmt.Errorf("invalid row %d in index %q", ids[i], plan.indexName)
		}
		match, err := plan.filter(raw)
		if err != nil {
			return err
		}
		if !match {
			continue
		}
		item := orderedRawRow{idx: int(ids[i]), raw: raw}
		if len(plan.orderCols) == 1 {
			item.key = raw[plan.orderCols[0]]
		}
		for j, retain := range projected {
			if !retain {
				raw[j] = nil
			}
		}
		if plan.limit == nil {
			top.items = append(top.items, item)
		} else {
			top.pushBounded(item, keep)
		}
	}
	return nil
}

// Extended numeric types such as FLOAT64 can preserve their input type.
// The integer and floating-point index blocks are disjoint, so seeking one
// of them without inspecting the rows would lose matches in the other.
func pagedSQLRangeBounds(table *storage.Table, pos int, term rangeTerm) (storage.IndexRangeBound, storage.IndexRangeBound, bool) {
	col := table.Cols[pos]
	if col.Affinity != storage.AffinityInteger && col.Affinity != storage.AffinityReal &&
		col.Type != storage.IntType && col.Type != storage.FloatType {
		return term.lo, term.hi, false
	}
	return pagedStreamRangeBounds(table, pos, term)
}
