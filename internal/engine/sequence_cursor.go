package engine

import (
	"context"
	"fmt"
	"slices"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// SequenceCursor owns the selected positions and output column mapping. The
// driver can release its prepared statement before the first call to Next.
// No page pins, borrowed cells or locks survive a Read.
type SequenceCursor struct {
	backend       *storage.PagedIndexBackend
	tenant, table string
	page          sequencePage
	columns       []bool
	positions     []int
	limit         int
	reverseIDs    []int64
	selection     *sequenceSelection
}

// A star also binds qualified names for row maps. Here each column is
// addressed by position, so those extra keys do not need to be stored.
func sequenceProjections(projs []simpleProjection) bool {
	for _, p := range projs {
		if p.colIdx < 0 {
			return false
		}
	}
	return distinctProjectionsSafe(projs)
}

func (page *sequencePage) cursor(env ExecEnv, plan *simpleSelectPlan, selection *sequenceSelection) *SequenceCursor {
	width := len(plan.projs)
	if width == 0 || (page.count == 0 && selection == nil) {
		return nil
	}
	limit := min(1024, max(1, 2048/width))
	wide := false
	for _, p := range plan.projs {
		switch plan.table.Cols[p.colIdx].Type {
		case storage.IntType, storage.Int8Type, storage.Int16Type, storage.Int32Type, storage.Int64Type, storage.FloatType, storage.Float32Type, storage.Float64Type, storage.BoolType:
		default:
			wide = true
		}
	}
	if wide {
		limit = min(limit, 128)
	} else if page.count <= limit && selection == nil {
		return nil
	}
	backend, ok := env.db.Backend().(*storage.PagedIndexBackend)
	if !ok {
		return nil
	}
	c := &SequenceCursor{
		backend:   backend,
		selection: selection,
		tenant:    plan.pagedSource.tenant,
		table:     plan.pagedSource.table,
		page:      *page,
		limit:     min(limit, page.count),
		columns:   make([]bool, len(plan.table.Cols)),
		positions: make([]int, width),
	}
	for i, p := range plan.projs {
		c.positions[i] = p.colIdx
		c.columns[p.colIdx] = true
	}
	return c
}

// Done reports whether the last batch has already been fetched.
func (c *SequenceCursor) Done() bool { return c.page.count == 0 }

// Read replaces consumed columns with the next batch, reusing their backing
// arrays. Empty columns at EOF are distinct from an error reading a later page.
func (c *SequenceCursor) Read(ctx context.Context, out *ColumnarResultSet) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("read ordered range: %v", v)
		}
	}()
	if err := checkCtx(ctx); err != nil {
		return err
	}
	n := min(c.limit, c.page.count)
	if out.Values == nil {
		// Keep a short first read even for clients that close a long
		// scalar range after just one row.
		n = min(n, 128)
		out.Values = make([][]any, len(c.positions))
		cells := make([]any, len(c.positions)*c.limit)
		for i := range out.Values {
			out.Values[i] = cells[:0:c.limit]
			cells = cells[c.limit:]
		}
	}
	return c.fill(ctx, out, n)
}

func (c *SequenceCursor) fill(ctx context.Context, out *ColumnarResultSet, n int) error {
	out.RowCount = 0
	for i, values := range out.Values {
		clear(values)
		out.Values[i] = values[:0]
	}
	if c.Done() {
		return nil
	}
	if c.selection != nil {
		return c.readSelection(ctx, out, n)
	}
	start, step := c.page.first, 1
	if c.page.reverse {
		start += c.page.count - n
		if c.reverseIDs != nil {
			start += n - 1
			step = -1
		}
	}
	used := 0
	var err error
	visit := func(id int, raw []any) (bool, error) {
		if want := start + step*out.RowCount; id != want {
			return false, fmt.Errorf("missing physical row %d in integer sequence", want)
		}
		used += c.appendRow(out, raw)
		return out.RowCount < n && used < sequencePayloadTarget, nil
	}
	if step < 0 {
		ids := c.reverseIDs[:n]
		for i := range ids {
			ids[i] = int64(start - i)
		}
		err = c.backend.VisitProjectedRows(ctx, c.tenant, c.table, ids, c.columns, visit)
	} else {
		err = c.backend.ScanRowInterval(ctx, c.tenant, c.table, start, n, c.columns, visit)
	}
	if err != nil {
		return err
	}
	if out.RowCount < n {
		if used < sequencePayloadTarget {
			return fmt.Errorf("integer sequence expected %d rows, found %d", n, out.RowCount)
		}
		// A partial forward batch does not contain the high end of a
		// descending page. Switch once to visiting physical IDs in reverse
		// order so later batches can stop on the exact payload boundary.
		if c.page.reverse && c.reverseIDs == nil {
			c.reverseIDs = make([]int64, c.limit)
			return c.fill(ctx, out, n)
		}
	}
	if !c.page.reverse {
		c.page.first += out.RowCount
	} else if step == 1 {
		for _, values := range out.Values {
			slices.Reverse(values)
		}
	}
	c.page.count -= out.RowCount
	return nil
}

// Stop after the row that crosses the payload target, so even an oversized
// first value makes progress.
const sequencePayloadTarget = 128 << 10

func (c *SequenceCursor) appendRow(out *ColumnarResultSet, raw []any) int {
	used := 0
	for i, col := range c.positions {
		value := raw[col]
		switch v := value.(type) {
		case []byte:
			used += len(v)
			value = slices.Clone(v)
		case string:
			used += len(v)
		case []float64:
			// The projected decoder allocates an owned vector.
			used += len(v) * 8
		}
		out.Values[i] = append(out.Values[i], value)
	}
	out.RowCount++
	return used
}
