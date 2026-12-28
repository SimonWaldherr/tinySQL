package engine

import (
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// A positive IN of complete text keys is fully covered by the unique
// index. NULL list entries cannot add matches to a WHERE clause. Keep
// bound keys and row locators out of the reusable plan.
type pagedKeyList struct {
	index   *storage.SecondaryIndex
	locator *storage.PagedIndexLocator
	column  int
	scan    storage.TextKeyScan
}

func planPagedKeyList(env ExecEnv, table *storage.Table, s *Select, columns map[string]int) (*pagedKeyList, error) {
	in, ok := s.Where.(*InExpr)
	if !ok || in.Negate || in.Subquery {
		return nil, nil
	}
	ref, ok := in.Expr.(*VarRef)
	if !ok {
		return nil, nil
	}
	col, ok := columns[strings.ToLower(ref.Name)]
	if !ok || !dmlTextColumn(table.Cols[col]) {
		return nil, nil
	}
	var index *storage.SecondaryIndex
	for _, idx := range table.Indexes {
		if idx == nil || !idx.Unique || len(idx.Columns) != 1 {
			continue
		}
		if pos, err := table.ColIndex(idx.Columns[0]); err == nil && pos == col && (index == nil || idx.Name < index.Name) {
			index = idx
		}
	}
	if index == nil {
		return nil, nil
	}
	keys := make([]string, 0, len(in.Values))
	for i, item := range in.Values {
		if i&255 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, err
			}
		}
		lit, ok := item.(*Literal)
		if !ok {
			return nil, nil
		}
		if lit.Val == nil {
			continue
		}
		key, ok := lit.Val.(string)
		if !ok {
			return nil, nil
		}
		keys = append(keys, key)
	}
	locator, ok, err := env.db.LocatePagedIndex(env.tenant, s.From.Table, index.Name)
	if err != nil || !ok {
		return nil, err
	}
	return &pagedKeyList{
		index: index, locator: locator, column: col,
		scan: storage.TextKeyScan{Keys: keys, End: len(keys), DecodeJSON: decodeDocumentFast},
	}, nil
}

func (list *pagedKeyList) prepare(plan *simpleSelectPlan, env ExecEnv, table *storage.Table, s *Select) (bool, error) {
	template, ok, err := loadSimpleTemplateForPredicate(table, s, true, nil)
	if !ok || err != nil {
		return ok, err
	}
	*plan = *template
	bindSimpleSelectExecution(plan, env)
	plan.table = table
	resetSimplePlanAccess(plan, len(list.scan.Keys))
	plan.where = s.Where
	plan.scanType = "PAGED INDEX MULTI SEEK"
	plan.indexName = list.index.Name
	plan.indexPredicates = list.index.Columns
	plan.indexPredicatesAreColumns = true
	plan.filterFullyCovered = true
	if s.Distinct || len(s.DistinctOn) != 0 || (plan.limit != nil && *plan.limit < 0) {
		return true, nil
	}
	if col, ok := simpleTypedOrderColumn(plan); ok && col == list.column {
		list.scan.KeyOrder = true
		list.scan.Desc = plan.orderBy[0].Desc
		plan.orderedIndexPage = true
	}
	if list.scan.KeyOrder || len(plan.orderBy) == 0 {
		list.projectDocumentField(plan)
		list.scan.End = boundedLimitRows(plan.limit, plan.offset, len(list.scan.Keys))
		// An unordered scan may need to evaluate expressions on skipped
		// rows. Only the ordered path projects after skipping the prefix.
		if list.scan.KeyOrder && plan.offset != nil {
			list.scan.Start = min(max(*plan.offset, 0), list.scan.End)
			plan.offset = nil // The cursor skips locators before decoding.
		}
	}
	return true, nil
}

func (list *pagedKeyList) load(env ExecEnv, plan *simpleSelectPlan) error {
	cursor, err := list.locator.OpenTextKeyCursor(env.ctx, list.scan)
	if err != nil {
		return err
	}
	plan.rows = make([][]any, 0, min(pagedResultStreamBatchRows, list.scan.End-list.scan.Start))
	for !cursor.Done() {
		if err := checkCtx(env.ctx); err != nil {
			return err
		}
		batch, err := cursor.NextBatch(pagedResultStreamBatchRows)
		if err != nil {
			return err
		}
		plan.rows = append(plan.rows, batch...)
	}
	plan.estimatedRows = len(plan.rows)
	return nil
}
