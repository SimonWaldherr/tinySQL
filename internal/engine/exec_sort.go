// ORDER BY. Sorting either sorts the whole result or, when a LIMIT bounds it,
// keeps only the rows that can still make the cut in a bounded heap. The heap
// implementations are written against their concrete element type rather than
// container/heap, whose any-typed interface costs one allocation per row.
package engine

import (
	"sort"
	"strings"
)

// applySortOrder applies ORDER BY sorting to rows. Sort keys are extracted
// once per row up front (same helper as applySortOrderWithLimit's TopN path)
// instead of re-looking them up from the row map on every comparator call —
// a map lookup per column per comparison adds up fast under sort.SliceStable's
// O(n log n) comparisons.
func applySortOrder(orderBy []OrderItem, outRows []Row) []Row {
	if len(orderBy) == 0 || len(outRows) <= 1 {
		return outRows
	}
	if len(orderBy) == 1 && !orderBy[0].NoCase {
		return applySortOrderSingle(orderBy[0], outRows)
	}
	lcOrdCols := make([]string, len(orderBy))
	for idx, oi := range orderBy {
		lcOrdCols[idx] = strings.ToLower(oi.Col)
	}
	items := make([]orderedValueRow, len(outRows))
	keyArena := make([]any, 0, len(outRows)*len(orderBy))
	for i, row := range outRows {
		var keys []any
		keyArena, keys = reserveKeySlots(keyArena, len(orderBy))
		items[i] = buildOrderByValues(row, lcOrdCols, keys)
		items[i].idx = i
	}
	sort.Sort(orderedValueRowsAsc{orderBy: orderBy, items: items})
	for i, item := range items {
		outRows[i] = item.row
	}
	return outRows
}

type orderedValueRow struct {
	row  Row
	keys []any
	// idx is the row's position in pre-sort order; comparators break key
	// ties on it, so the unstable sort.Sort (pdqsort) reproduces exactly the
	// order sort.Stable produced, without symMerge's extra element moves.
	idx int
}

type orderedValueRowHeap struct {
	orderBy []OrderItem
	items   []orderedValueRow
}

func (h orderedValueRowHeap) Len() int { return len(h.items) }

func (h orderedValueRowHeap) Less(i, j int) bool {
	// Root = worst retained row; among equal keys the later row is worse, so
	// the bounded top-N keeps exactly the rows a full stable sort plus
	// truncation would keep.
	return compareOrderedValueRowsStable(h.orderBy, h.items[i], h.items[j]) > 0
}

func (h orderedValueRowHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
}

// Concrete heap operations avoid container/heap's per-row interface boxing.
// All of the first keepCount rows are retained, so build their heap bottom up
// once, in O(keepCount), instead of restoring it after every insertion.
func orderedValueRowHeapPush(h *orderedValueRowHeap, v orderedValueRow, keepCount int) {
	h.items = append(h.items, v)
	if len(h.items) == keepCount {
		for i := len(h.items)/2 - 1; i >= 0; i-- {
			orderedValueRowHeapDown(*h, i)
		}
	}
}

func orderedValueRowHeapDown(h orderedValueRowHeap, i0 int) {
	n := h.Len()
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1
		if j2 := j1 + 1; j2 < n && h.Less(j2, j1) {
			j = j2
		}
		if !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		i = j
	}
}

// Return only discarded keys: retained heap entries must never alias the
// next candidate's writable scratch space.
func (h *orderedValueRowHeap) pushBounded(item orderedValueRow, keepCount int) []any {
	if keepCount <= 0 {
		return item.keys
	}
	if len(h.items) < keepCount {
		orderedValueRowHeapPush(h, item, keepCount)
		return nil
	}
	if compareOrderedValueRowsStable(h.orderBy, h.items[0], item) > 0 {
		reusable := h.items[0].keys
		h.items[0] = item
		orderedValueRowHeapDown(*h, 0)
		return reusable
	}
	return item.keys
}

// orderedValueRowsAsc adapts a []orderedValueRow slice to sort.Interface with
// a concrete Swap. sort.Slice/SliceStable instead build their Swap from
// reflect.Swapper, which falls back to a generic reflect-driven memmove for
// any element type it doesn't special-case (anything above 16 bytes, or
// smaller but containing pointers) — orderedValueRow (a Row map pointer plus
// a keys slice) hits that slow path on every swap. A concrete Swap is a
// plain two-field assignment, same fix already applied to the heap types
// below via orderedValueRowHeapPush/Fix instead of container/heap.
type orderedValueRowsAsc struct {
	orderBy []OrderItem
	items   []orderedValueRow
}

func (s orderedValueRowsAsc) Len() int { return len(s.items) }
func (s orderedValueRowsAsc) Less(i, j int) bool {
	return compareOrderedValueRowsStable(s.orderBy, s.items[i], s.items[j]) < 0
}
func (s orderedValueRowsAsc) Swap(i, j int) { s.items[i], s.items[j] = s.items[j], s.items[i] }

func compareOrderedValueRowsStable(orderBy []OrderItem, a, b orderedValueRow) int {
	if order := compareOrderedValueRows(orderBy, a, b); order != 0 {
		return order
	}
	return a.idx - b.idx
}

func hasNoCaseOrder(order []OrderItem) bool {
	for _, o := range order {
		if o.NoCase {
			return true
		}
	}
	return false
}

// SQLite NOCASE folds ASCII only. Preserve all original output bytes.
func compareNoCase(a, b string) int {
	for i := 0; i < min(len(a), len(b)); i++ {
		x, y := a[i], b[i]
		if x >= 'A' && x <= 'Z' {
			x += 'a' - 'A'
		}
		if y >= 'A' && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return int(x) - int(y)
		}
	}
	return len(a) - len(b)
}
func compareOrderedValueRows(orderBy []OrderItem, a, b orderedValueRow) int {
	for i, oi := range orderBy {
		if oi.NoCase {
			left, lok := a.keys[i].(string)
			right, rok := b.keys[i].(string)
			if lok && rok {
				cmp := compareNoCase(left, right)
				if oi.Desc {
					cmp = -cmp
				}
				if cmp != 0 {
					return cmp
				}
				continue
			}
		}
		cmp := compareOrderedValueNulls(a.keys[i], b.keys[i], oi.Desc, oi.Nulls)
		if cmp != 0 {
			return cmp
		}
	}
	return 0
}

func buildOrderByValues(row Row, lcOrdCols []string, keys []any) orderedValueRow {
	for i, col := range lcOrdCols {
		keys[i] = row[col]
	}
	return orderedValueRow{row: row, keys: keys}
}

type orderedValueRowSingle struct {
	row Row
	key any
	idx int
}

type orderedValueRowsSingleAsc struct {
	nulls NullOrder
	desc  bool
	items []orderedValueRowSingle
}

func (s orderedValueRowsSingleAsc) Len() int { return len(s.items) }
func (s orderedValueRowsSingleAsc) Less(i, j int) bool {
	if cmp := compareOrderedValueNulls(s.items[i].key, s.items[j].key, s.desc, s.nulls); cmp != 0 {
		return cmp < 0
	}
	return s.items[i].idx < s.items[j].idx
}
func (s orderedValueRowsSingleAsc) Swap(i, j int) { s.items[i], s.items[j] = s.items[j], s.items[i] }

type orderedValueRowSingleHeap struct {
	nulls NullOrder
	desc  bool
	items []orderedValueRowSingle
}

func (h orderedValueRowSingleHeap) Len() int { return len(h.items) }

func (h orderedValueRowSingleHeap) Less(i, j int) bool {
	// See orderedValueRowHeap.Less: later rows lose ties, matching a full
	// stable sort plus truncation.
	if cmp := compareOrderedValueNulls(h.items[i].key, h.items[j].key, h.desc, h.nulls); cmp != 0 {
		return cmp > 0
	}
	return h.items[i].idx > h.items[j].idx
}

func (h orderedValueRowSingleHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
}

func orderedValueRowSingleHeapPush(h *orderedValueRowSingleHeap, v orderedValueRowSingle, keepCount int) {
	h.items = append(h.items, v)
	if len(h.items) == keepCount {
		for i := len(h.items)/2 - 1; i >= 0; i-- {
			orderedValueRowSingleHeapDown(*h, i)
		}
	}
}

func orderedValueRowSingleHeapDown(h orderedValueRowSingleHeap, i0 int) {
	n := h.Len()
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1
		if j2 := j1 + 1; j2 < n && h.Less(j2, j1) {
			j = j2
		}
		if !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		i = j
	}
}

func (h *orderedValueRowSingleHeap) pushBounded(item orderedValueRowSingle, keepCount int) {
	if keepCount <= 0 {
		return
	}
	if len(h.items) < keepCount {
		orderedValueRowSingleHeapPush(h, item, keepCount)
		return
	}
	if compareOrderedValueNulls(h.items[0].key, item.key, h.desc, h.nulls) > 0 {
		h.items[0] = item
		orderedValueRowSingleHeapDown(*h, 0)
	}
}

func applySortOrderSingle(orderBy OrderItem, outRows []Row) []Row {
	lcOrdCol := strings.ToLower(orderBy.Col)
	items := make([]orderedValueRowSingle, len(outRows))
	for i, row := range outRows {
		items[i] = orderedValueRowSingle{
			row: row,
			key: row[lcOrdCol],
			idx: i,
		}
	}
	sort.Sort(orderedValueRowsSingleAsc{
		desc:  orderBy.Desc,
		nulls: orderBy.Nulls,
		items: items,
	})
	for i, item := range items {
		outRows[i] = item.row
	}
	return outRows
}

func applySortOrderWithLimit(orderBy []OrderItem, outRows []Row, limit, offset *int) []Row {
	if len(orderBy) == 0 || len(outRows) <= 1 {
		return outRows
	}
	if len(orderBy) == 1 && !orderBy[0].NoCase {
		return applySortOrderWithLimitSingle(orderBy[0], outRows, limit, offset)
	}
	if limit != nil && *limit <= 0 {
		return []Row{}
	}
	if limit == nil && offset == nil {
		return applySortOrder(orderBy, outRows)
	}

	lcOrdCols := make([]string, len(orderBy))
	for idx, oi := range orderBy {
		lcOrdCols[idx] = strings.ToLower(oi.Col)
	}

	keepCount := boundedLimitRows(limit, offset, len(outRows))
	if keepCount <= 0 {
		return []Row{}
	}

	var items []orderedValueRow
	var keyArena, reusableKeys []any
	var topRows orderedValueRowHeap
	// For large pages the heap retains most rows and then sorts them anyway.
	// Sorting once avoids that extra heap maintenance; small pages retain
	// the bounded allocation and comparison cost of the TopN path. Above
	// the 90% cutover, full sorting uses at most a ninth more storage for
	// items and keys than the heap would retain.
	useTopN := limit != nil && keepCount < len(outRows) && keepCount <= len(outRows)-len(outRows)/10
	if useTopN {
		keyArena = make([]any, 0, min(keepCount+1, rawKeyArenaChunkRows)*len(orderBy))
		topRows = orderedValueRowHeap{
			orderBy: orderBy,
			items:   make([]orderedValueRow, 0, min(cap(outRows), keepCount)),
		}
	} else {
		items = make([]orderedValueRow, 0, len(outRows))
		keyArena = make([]any, 0, len(outRows)*len(orderBy))
	}

	for i, row := range outRows {
		keys := reusableKeys
		if keys == nil {
			keyArena, keys = reserveKeySlots(keyArena, len(orderBy))
		}
		item := buildOrderByValues(row, lcOrdCols, keys)
		item.idx = i
		if useTopN {
			reusableKeys = topRows.pushBounded(item, keepCount)
		} else {
			items = append(items, item)
		}
	}
	if useTopN {
		items = topRows.items
	}

	sort.Sort(orderedValueRowsAsc{orderBy: orderBy, items: items})

	sorted := make([]Row, keepCount)
	for i, item := range items[:keepCount] {
		sorted[i] = item.row
	}
	return sorted
}

func applySortOrderWithLimitSingle(orderBy OrderItem, outRows []Row, limit, offset *int) []Row {
	if limit != nil && *limit <= 0 {
		return []Row{}
	}
	if limit == nil && offset == nil {
		return applySortOrderSingle(orderBy, outRows)
	}

	lcOrdCol := strings.ToLower(orderBy.Col)
	keepCount := boundedLimitRows(limit, offset, len(outRows))
	if keepCount <= 0 {
		return []Row{}
	}

	var items []orderedValueRowSingle
	// Match the multi-column cutover: keeping almost every row in a heap
	// adds work before sorting the same page. A full sort also preserves
	// pdqsort's linear behavior for already ordered input.
	useTopN := limit != nil && keepCount < len(outRows) && keepCount <= len(outRows)-len(outRows)/10
	var topRows orderedValueRowSingleHeap
	if useTopN {
		topRows = orderedValueRowSingleHeap{
			desc:  orderBy.Desc,
			nulls: orderBy.Nulls,
			items: make([]orderedValueRowSingle, 0, min(cap(outRows), keepCount)),
		}
	} else {
		items = make([]orderedValueRowSingle, 0, len(outRows))
	}

	for i, row := range outRows {
		item := orderedValueRowSingle{row: row, key: row[lcOrdCol], idx: i}
		if useTopN {
			topRows.pushBounded(item, keepCount)
		} else {
			items = append(items, item)
		}
	}
	if useTopN {
		items = topRows.items
	}

	sort.Sort(orderedValueRowsSingleAsc{
		desc:  orderBy.Desc,
		nulls: orderBy.Nulls,
		items: items,
	})

	sorted := make([]Row, keepCount)
	for i, item := range items[:keepCount] {
		sorted[i] = item.row
	}
	return sorted
}
