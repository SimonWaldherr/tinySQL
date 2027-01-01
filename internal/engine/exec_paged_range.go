package engine

import (
	"fmt"
	"math"
	"slices"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const pagedRangeBatchSize = 1024

// readPagedSelect consumes an immutable source without loading the table.
// Scans in result order can stop as soon as the requested page is full.
// Other index scans restore physical order, including ties on ORDER BY keys.
func readPagedSelect(env ExecEnv, plan *simpleSelectPlan) error {
	backend, ok := env.db.Backend().(*storage.PagedIndexBackend)
	if !ok || !backend.IsReadOnly() {
		return fmt.Errorf("paged SELECT source is unavailable")
	}
	source := plan.pagedSource
	inOrder := plan.orderedIndexPage || (source.indexName == "" && len(plan.orderBy) == 0)
	var err error
	if source.sequence != nil {
		err = source.sequence.read(env, plan, nil)
	} else {
		columns, projected := pagedSelectColumns(plan, inOrder || plan.limit == nil)
		if inOrder {
			err = readInOrderPage(env, backend, plan, columns, projected)
		} else {
			err = readRankedPage(env, backend, plan, columns, projected)
		}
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

// Both endpoints must lie in the same integer block. A one-sided scan
// can also reach real or text keys on a column with integer affinity.
func pagedRangeLeadsOrder(plan *simpleSelectPlan, r *rangeIndexPlan) bool {
	if r.lo.Absent || r.hi.Absent || len(plan.orderCols) == 0 || plan.orderBy[0].Desc {
		return false
	}
	pos, err := plan.table.ColIndex(r.index.Columns[len(r.prefix)])
	if err != nil || pos != plan.orderCols[0] {
		return false
	}
	real, ok := pagedStreamRangeKind(plan.table.Cols[pos])
	return ok && !real
}

// A shorter scan must not hide an error in a later row. The range endpoints
// prove the integer encoding of the leading sort column, even with SQLite
// affinity. Equality prefix components are fixed by their encoded keys.
func pagedPagePredicateSafe(plan *simpleSelectPlan, r *rangeIndexPlan, expr Expr) bool {
	if b, ok := expr.(*Binary); ok {
		if b.Op == "AND" {
			return pagedPagePredicateSafe(plan, r, b.Left) && pagedPagePredicateSafe(plan, r, b.Right)
		}
		if pos, v, found := literalEqualityTerm(b, plan.colIndex); found && isComparisonOp(b.Op) {
			if pos == plan.orderCols[0] && isIntegerSQLValue(v) {
				return true
			}
			for i, value := range r.prefix {
				col, err := plan.table.ColIndex(r.index.Columns[i])
				if err == nil && pos == col && b.Op == "=" && storage.CanonicalIndexValueEqual(value, v) {
					return true
				}
			}
		}
	}
	return schemaPredicateCannotFail(plan.table, plan.colIndex, expr)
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

func readInOrderPage(env ExecEnv, backend *storage.PagedIndexBackend, plan *simpleSelectPlan, columns, projected []bool) error {
	source := plan.pagedSource
	plan.rows = make([][]any, 0)
	skip := 0
	if plan.offset != nil {
		skip = max(0, *plan.offset)
	}
	var skipped []any
	if skip > 0 && plan.where != nil && source.indexName == "" {
		for _, p := range plan.projs {
			if p.colIdx < 0 {
				// Filtered SELECT evaluates expressions on skipped rows too.
				skipped = make([]any, len(plan.projs))
				break
			}
		}
	}
	visit := func(_ int, row []any) (bool, error) {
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
	}
	if source.indexName == "" {
		return backend.ScanProjectedRows(env.ctx, source.tenant, source.table, columns, visit)
	}
	first := boundedLimitRows(plan.limit, plan.offset, pagedRangeBatchSize)
	return walkPagedIndex(env, source, first, func(_ *storage.PagedRowCursor, ids []int64) (bool, error) {
		if cap(plan.rows) == 0 {
			plan.rows = slices.Grow(plan.rows, len(ids))
		}
		err := backend.VisitProjectedRows(env.ctx, source.tenant, source.table, ids, columns, visit)
		return plan.limit == nil || len(plan.rows) < *plan.limit, err
	})
}

func readRankedPage(env ExecEnv, backend *storage.PagedIndexBackend, plan *simpleSelectPlan, columns, projected []bool) error {
	source := plan.pagedSource
	keep := boundedLimitRows(plan.limit, plan.offset, math.MaxInt)
	top := orderedRawRowHeap{plan: plan}
	var keys []any
	visit := func(id int, row []any) (bool, error) {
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
		// Avoid boxing sort keys for rows discarded by WHERE.
		var filterColumns []bool
		if plan.where != nil && columns != nil {
			filterColumns = pagedReadColumns(plan.colIndex, len(columns), plan.where)
		}
		if err := backend.ScanFilteredRows(env.ctx, source.tenant, source.table, columns, filterColumns, plan.filter, visit); err != nil {
			return err
		}
	} else if err := scanPagedCandidates(env, backend, source, columns, &top, keep, func(id int, row []any) (bool, error) {
		if match, err := plan.filter(row); !match || err != nil {
			return true, err
		}
		return visit(id, row)
	}); err != nil {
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
	first := pagedRangeBatchSize
	ordered := source.orderedPrefix
	if ordered {
		first = min(first, keep)
	}
	return walkPagedIndex(env, source, first, func(cursor *storage.PagedRowCursor, ids []int64) (bool, error) {
		// Adjacent locators can share a leaf. Without ORDER BY a later
		// physical position cannot displace an earlier page.
		slices.Sort(ids)
		if len(top.plan.orderBy) == 0 && len(top.items) == keep {
			cut, _ := slices.BinarySearch(ids, int64(top.items[0].idx))
			ids = ids[:cut]
		}
		if len(ids) == 0 {
			return true, nil
		}
		if err := backend.VisitProjectedRows(env.ctx, source.tenant, source.table, ids, columns, visit); err != nil {
			return false, err
		}
		// Once the heap is full, later groups cannot improve the page.
		// Finish this group for secondary sort terms and physical ties.
		if ordered && len(top.items) == keep {
			cursor.FinishIntegerGroup(source.prefixBytes)
			ordered = false
		}
		return true, nil
	})
}

func walkPagedIndex(env ExecEnv, source *pagedSimpleSelectSource, first int, visit func(*storage.PagedRowCursor, []int64) (bool, error)) error {
	cursor, err := source.openCursor(env.db)
	if err != nil {
		return err
	}
	var batch [pagedRangeBatchSize]int64
	size := first
	for !cursor.Done() {
		if err := checkCtx(env.ctx); err != nil {
			return err
		}
		ids, err := cursor.NextRowIDs(batch[:size])
		if err != nil {
			return err
		}
		if len(ids) != 0 {
			if more, err := visit(cursor, ids); err != nil || !more {
				return err
			}
		}
		// Residual predicates can reject an entire short LIMIT batch.
		size = min(2*size, len(batch))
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
