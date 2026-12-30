package engine

import (
	"fmt"
	"math"
	"slices"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// readPagedSelect consumes an immutable source without loading the table.
// Physical scans can stop as soon as the requested unordered page is full.
// Index scans restore physical order, including ties on ORDER BY keys.
func readPagedSelect(env ExecEnv, plan *simpleSelectPlan) error {
	backend, ok := env.db.Backend().(*storage.PagedIndexBackend)
	if !ok || !backend.IsReadOnly() {
		return fmt.Errorf("paged SELECT source is unavailable")
	}
	source := plan.pagedSource
	sequential := source.indexName == "" && len(plan.orderBy) == 0
	columns, projected := pagedSelectColumns(plan, sequential || plan.limit == nil)
	var err error
	if sequential {
		err = readSequentialPage(env, backend, plan, columns, projected)
	} else {
		err = readRankedPage(env, backend, plan, columns, projected)
	}
	if err != nil {
		return err
	}
	plan.offset = nil
	plan.orderedIndexPage = len(plan.orderBy) != 0
	plan.filterFullyCovered = true
	plan.estimatedRows = len(plan.rows)
	return nil
}

// A bounded sort needs only keys and row IDs until the page is known.
// Other scans can fetch the output columns during the first pass.
func pagedSelectColumns(plan *simpleSelectPlan, includeOutput bool) (columns, projected []bool) {
	width := len(plan.table.Cols)
	projected = make([]bool, width)
	for _, p := range plan.projs {
		if err := markRawColumnRefs(plan.colIndex, p.expr, projected); err != nil {
			projected = nil
			break
		}
	}
	columns = pagedReadColumns(plan.colIndex, width, plan.where)
	for _, e := range plan.orderExprs {
		if err := markRawColumnRefs(plan.colIndex, e, columns); err != nil {
			return nil, projected
		}
	}
	if includeOutput {
		if projected == nil {
			return nil, nil
		}
		for i := range columns {
			columns[i] = columns[i] || projected[i]
		}
	}
	return columns, projected
}

// Preserve the raw column positions expected by the compiled projection,
// but release values used only for filtering or sorting.
func copyPagedProjection(raw []any, projected []bool) []any {
	row := make([]any, len(raw))
	for i, value := range raw {
		if projected == nil || projected[i] {
			row[i] = clonePagedValue(value)
		}
	}
	return row
}

func readSequentialPage(env ExecEnv, backend *storage.PagedIndexBackend, plan *simpleSelectPlan, columns, projected []bool) error {
	source := plan.pagedSource
	plan.rows = make([][]any, 0)
	skip := 0
	if plan.offset != nil {
		skip = max(0, *plan.offset)
	}
	var skipped []any
	if skip > 0 && plan.where != nil {
		for _, p := range plan.projs {
			if p.colIdx < 0 {
				// Filtered SELECT evaluates expressions on skipped rows too.
				skipped = make([]any, len(plan.projs))
				break
			}
		}
	}
	return backend.ScanProjectedRows(env.ctx, source.tenant, source.table, columns, func(_ int, row []any) (bool, error) {
		if match, err := plan.filter(row); !match || err != nil {
			return true, err
		}
		if skip > 0 {
			skip--
			if skipped != nil {
				return true, projectRawValues(plan, row, skipped)
			}
			return true, nil
		}
		plan.rows = append(plan.rows, copyPagedProjection(row, projected))
		return plan.limit == nil || len(plan.rows) < *plan.limit, nil
	})
}

func readRankedPage(env ExecEnv, backend *storage.PagedIndexBackend, plan *simpleSelectPlan, columns, projected []bool) error {
	source := plan.pagedSource
	keep := boundedLimitRows(plan.limit, plan.offset, math.MaxInt)
	top := orderedRawRowHeap{plan: plan}
	var keys []any
	visit := func(id int, row []any) (bool, error) {
		if match, err := plan.filter(row); !match || err != nil {
			return true, err
		}
		item := orderedRawRow{idx: id}
		if len(plan.orderExprs) > 1 {
			if keys == nil {
				keys = make([]any, len(plan.orderExprs))
			}
			item.keys = keys
		}
		for i, expr := range plan.orderExprs {
			var key any
			if plan.orderCols != nil {
				key = row[plan.orderCols[i]]
			} else {
				var err error
				if key, err = evalRawExpr(plan, row, expr); err != nil {
					return false, err
				}
			}
			if item.keys == nil {
				item.key = key
			} else {
				item.keys[i] = key
			}
		}
		if len(top.items) == keep && compareOrderedRawRows(plan, &top.items[0], &item) <= 0 {
			return true, nil
		}
		item.key = clonePagedValue(item.key)
		for i, key := range item.keys {
			item.keys[i] = clonePagedValue(key)
		}
		if plan.limit == nil {
			item.raw = copyPagedProjection(row, projected)
			top.items = append(top.items, item)
			keys = nil
		} else {
			keys = top.pushAccepted(item, keep)
		}
		return true, nil
	}
	if source.indexName == "" {
		if err := backend.ScanProjectedRows(env.ctx, source.tenant, source.table, columns, visit); err != nil {
			return err
		}
	} else if err := scanPagedCandidates(env, backend, source, columns, &top, keep, visit); err != nil {
		return err
	}
	slices.SortFunc(top.items, func(a, b orderedRawRow) int { return compareOrderedRawRows(plan, &a, &b) })
	if plan.offset != nil {
		top.items = top.items[min(max(*plan.offset, 0), len(top.items)):]
	}
	plan.rows = make([][]any, 0, len(top.items))
	if plan.limit == nil {
		for _, item := range top.items {
			plan.rows = append(plan.rows, item.raw)
		}
		return nil
	}
	ids := make([]int64, len(top.items))
	for i := range top.items {
		ids[i] = int64(top.items[i].idx)
	}
	return backend.VisitProjectedRows(env.ctx, source.tenant, source.table, ids, projected, func(_ int, row []any) (bool, error) {
		plan.rows = append(plan.rows, copyPagedProjection(row, projected))
		return true, nil
	})
}

func scanPagedCandidates(env ExecEnv, backend *storage.PagedIndexBackend, source *pagedSimpleSelectSource, columns []bool, top *orderedRawRowHeap, keep int, visit func(int, []any) (bool, error)) error {
	cursor, err := source.openCursor(env.db)
	if err != nil {
		return err
	}
	var batch [1024]int64
	for !cursor.Done() {
		if err := checkCtx(env.ctx); err != nil {
			return err
		}
		ids, err := cursor.NextRowIDs(batch[:])
		if err != nil {
			return err
		}
		// Adjacent locators can share a leaf. Without ORDER BY a later
		// physical position cannot displace an earlier page.
		slices.Sort(ids)
		if len(top.plan.orderBy) == 0 && len(top.items) == keep {
			cut, _ := slices.BinarySearch(ids, int64(top.items[0].idx))
			ids = ids[:cut]
		}
		if len(ids) != 0 {
			if err := backend.VisitProjectedRows(env.ctx, source.tenant, source.table, ids, columns, visit); err != nil {
				return err
			}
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
