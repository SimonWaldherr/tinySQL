package engine

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// sequencePage describes the final physical interval after OFFSET and LIMIT.
// Descending pages read the same leaf chain forward and reverse the output.
type sequencePage struct {
	first, count int
	reverse      bool
}

func planSequencePage(env ExecEnv, plan *simpleSelectPlan) *sequencePage {
	if len(plan.orderCols) != 1 {
		return nil
	}
	bounds, ok := bindIntegerBounds(plan.where, plan.colIndex)
	if !ok || bounds.column != plan.orderCols[0] {
		return nil
	}
	locator, name := sequenceLocator(env, plan, bounds.column)
	if locator == nil {
		return nil
	}
	plan.indexName = name
	base, n := locator.IntegerSequence()
	if n > math.MaxInt {
		return nil
	}
	page := &sequencePage{reverse: plan.orderBy[0].Desc}
	lo, hi := max(base, bounds.minimum), min(base+(n-1), bounds.maximum)
	if lo > hi {
		return page
	}
	available := int(hi-lo) + 1
	skip := 0
	if plan.offset != nil {
		skip = min(available, max(0, *plan.offset))
	}
	end := boundedLimitRows(plan.limit, plan.offset, available)
	page.first, page.count = int(lo-base)+skip, end-skip
	if page.reverse {
		page.first = int(lo-base) + available - end
	}
	return page
}

func sequenceLocator(env ExecEnv, plan *simpleSelectPlan, column int) (*storage.PagedIndexLocator, string) {
	if column < 0 || column >= len(plan.table.Cols) {
		return nil, ""
	}
	for _, idx := range plan.table.Indexes {
		if idx == nil || !idx.Unique || len(idx.Columns) != 1 || !strings.EqualFold(idx.Columns[0], plan.table.Cols[column].Name) {
			continue
		}
		locator, found, err := env.db.LocatePagedIndex(env.tenant, plan.table.Name, idx.Name)
		if !found || err != nil {
			continue
		}
		_, n := locator.IntegerSequence()
		if n == 0 {
			continue
		}
		return locator, idx.Name
	}
	return nil, ""
}

func (page *sequencePage) read(env ExecEnv, plan *simpleSelectPlan, out *ColumnarResultSet) error {
	if err := checkCtx(env.ctx); err != nil {
		return err
	}
	source := plan.pagedSource
	backend, ok := env.db.Backend().(*storage.PagedIndexBackend)
	if !ok {
		return fmt.Errorf("paged SELECT source is unavailable")
	}
	_, projected := pagedSelectColumns(plan, true)
	if out != nil {
		// Callers requesting a full result already need all of these
		// cells. Avoid geometric growth up to 32 MiB of interface slots.
		capacity := min(page.count, max(1, (2<<20)/max(len(plan.outputCols), 1)))
		*out = newColumnarResult(plan.outputCols, capacity)
	} else {
		plan.rows = make([][]any, 0, min(page.count, 4096))
	}
	if page.count == 0 {
		return nil
	}
	seen := 0
	err := backend.ScanRowInterval(env.ctx, source.tenant, source.table, page.first, page.count, projected, func(id int, raw []any) (bool, error) {
		if id != page.first+seen {
			return false, fmt.Errorf("missing physical row %d in integer sequence", page.first+seen)
		}
		if out != nil {
			for i, p := range plan.projs {
				out.Values[i] = append(out.Values[i], clonePagedValue(raw[p.colIdx]))
			}
		} else {
			plan.rows = append(plan.rows, copyPagedProjection(raw, projected))
		}
		seen++
		return seen < page.count, nil
	})
	if err != nil {
		return err
	}
	if seen != page.count {
		return fmt.Errorf("integer sequence expected %d rows, found %d", page.count, seen)
	}
	if out != nil {
		out.RowCount = seen
		if page.reverse {
			for _, values := range out.Values {
				slices.Reverse(values)
			}
		}
	} else if page.reverse {
		slices.Reverse(plan.rows)
	}
	return nil
}
