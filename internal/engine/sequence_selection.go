package engine

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"slices"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// A secondary index (e.g. x,y) can visit a dense integer key in arbitrary
// order. Store only matching physical positions until the driver needs the
// output. Sparse selections should never allocate in proportion to table size.
type sequenceSelection struct {
	base    int64
	keyOnly bool
	sparse  []int64
	bitmap  []uint64
	word    int
	batch   []int64
	pending []int64
}

func (s *sequenceSelection) add(id, words int) {
	if s.bitmap == nil {
		s.sparse = append(s.sparse, int64(id))
		if len(s.sparse) < words {
			return
		}
		// At this density a bitmap costs no more than the list of positions.
		s.bitmap = make([]uint64, words)
		for _, pos := range s.sparse {
			s.bitmap[pos/64] |= 1 << (pos % 64)
		}
		s.sparse = nil
		return
	}
	s.bitmap[id/64] |= 1 << (id % 64)
}

func (s *sequenceSelection) next(reverse bool) int64 {
	if s.bitmap == nil {
		id := s.sparse[0]
		s.sparse = s.sparse[1:]
		return id
	}
	for s.bitmap[s.word] == 0 {
		if reverse {
			s.word--
		} else {
			s.word++
		}
	}
	w := s.bitmap[s.word]
	bit := bits.TrailingZeros64(w)
	if reverse {
		bit = 63 - bits.LeadingZeros64(w)
	}
	s.bitmap[s.word] &^= 1 << bit
	return int64(s.word)*64 + int64(bit)
}

// Limit queries already have a bounded top-N heap. Only replace an
// unbounded sort when the immutable index proves key = base + row ID.
func selectSequenceCursor(env ExecEnv, plan *simpleSelectPlan) (*SequenceCursor, error) {
	source := plan.pagedSource
	if plan.limit != nil || plan.offset != nil || plan.orderedIndexPage || source.indexName == "" || len(plan.orderCols) != 1 {
		return nil, nil
	}
	col := plan.orderCols[0]
	locator, _ := sequenceLocator(env, plan, col)
	if locator == nil {
		return nil, nil
	}
	base, total := locator.IntegerSequence()
	if total > math.MaxInt {
		return nil, nil
	}
	backend := env.db.Backend().(*storage.PagedIndexBackend)
	selection := &sequenceSelection{base: base, keyOnly: len(plan.projs) == 1 && plan.projs[0].colIdx == col}
	columns := pagedReadColumns(plan.colIndex, len(plan.table.Cols), plan.where)
	words := int((total-1)/64 + 1)
	page := sequencePage{reverse: plan.orderBy[0].Desc}
	visit := func(id int, row []any) (bool, error) {
		if int64(id) >= total {
			return false, fmt.Errorf("physical row %d exceeds integer sequence", id)
		}
		if match, err := plan.filter(row); !match || err != nil {
			return true, err
		}
		selection.add(id, words)
		page.count++
		return true, nil
	}
	err := walkPagedIndex(env, source, pagedRangeBatchSize, func(_ *storage.PagedRowCursor, ids []int64) (bool, error) {
		slices.Sort(ids)
		return true, backend.VisitProjectedRows(env.ctx, source.tenant, source.table, ids, columns, visit)
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(selection.sparse)
	if page.reverse {
		slices.Reverse(selection.sparse)
		selection.word = words - 1
	}
	return page.cursor(env, plan, selection), nil
}

func (c *SequenceCursor) readSelection(ctx context.Context, out *ColumnarResultSet, n int) error {
	sel := c.selection
	if sel.keyOnly {
		for range n {
			out.Values[0] = append(out.Values[0], sel.base+sel.next(c.page.reverse))
		}
		out.RowCount = n
		c.page.count -= n
		return nil
	}
	// A payload-limited read can leave part of the batch for the next call.
	if len(sel.pending) == 0 {
		if sel.batch == nil {
			sel.batch = make([]int64, c.limit)
		}
		sel.pending = sel.batch[:n]
		for i := range sel.pending {
			sel.pending[i] = sel.next(c.page.reverse)
		}
	}
	used := 0
	err := c.backend.VisitProjectedRows(ctx, c.tenant, c.table, sel.pending, c.columns, func(_ int, raw []any) (bool, error) {
		used += c.appendRow(out, raw)
		return used < sequencePayloadTarget, nil
	})
	if err != nil {
		return err
	}
	sel.pending = sel.pending[out.RowCount:]
	c.page.count -= out.RowCount
	return nil
}
