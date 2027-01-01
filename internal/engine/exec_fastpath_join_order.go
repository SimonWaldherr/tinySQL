package engine

import (
	"cmp"
	"container/heap"
	"math"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func canRankSimpleJoin(env ExecEnv, join *simpleJoinPlan) (bool, error) {
	// Tie order and floating-point accumulation depend on probe order. The
	// generic inner hash join probes the left input only when it is larger.
	if len(join.left.Rows) <= hashJoinThreshold || len(join.left.Rows) <= len(join.right.Rows) {
		return false, nil
	}
	return nativeSimpleJoinKeys(env, join)
}

func nativeSimpleJoinKeys(env ExecEnv, join *simpleJoinPlan) (bool, error) {
	ok, err := nativeJoinColumn(env, join.left, join.leftKey)
	if !ok || err != nil {
		return ok, err
	}
	return nativeJoinColumn(env, join.right, join.rightKey)
}

func nativeJoinColumn(env ExecEnv, table *storage.Table, column int) (bool, error) {
	if err := checkCtx(env.ctx); err != nil {
		return true, err
	}
	if numericColumnProfileFor(table).only(column, indexInteger|indexFloat|indexText|indexNull) {
		return true, nil
	}
	// The profile groups bool with other types. Inspect those keys directly.
	return nativeHashJoinKeys(env, table.Rows, column)
}

// A ranked probe can change evaluation order or stop early. Require every
// term to be safe on just one input, rechecking runtime types after writes.
func (p *simpleJoinPlan) rankedFiltersSafe() bool {
	return p.where == nil &&
		(p.leftWhere == nil || safePagePredicate(p.leftIndex, numericColumnProfileFor(p.left), p.leftWhere)) &&
		(p.rightWhere == nil || safePagePredicate(p.rightIndex, numericColumnProfileFor(p.right), p.rightWhere))
}

func nativeHashJoinKeys(env ExecEnv, rows [][]any, col int) (bool, error) {
	// comparableKeyPart preserves these interface values, so both hash
	// tables match exactly the same keys even for mixed runtime types.
	for i, row := range rows {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return true, err
			}
		}
		switch row[col].(type) {
		case nil, int, int64, float64, bool, string:
		default:
			return false, nil
		}
	}
	return true, nil
}

func rankedJoinColumnIndexes(left, right *storage.Table, leftAlias, rightAlias string) (map[string]int, map[string]int) {
	leftAlias, rightAlias = strings.ToLower(leftAlias), strings.ToLower(rightAlias)
	if leftAlias == rightAlias {
		return nil, nil
	}
	return rankedJoinColumnIndex(left, leftAlias), rankedJoinColumnIndex(right, rightAlias)
}

// Use the alias-qualified names present in the materialized join. A column
// name containing a dot could overwrite a qualified key when rows merge.
func rankedJoinColumnIndex(table *storage.Table, alias string) map[string]int {
	index := make(map[string]int, len(table.Cols))
	prefix := alias + "."
	for i, col := range table.Cols {
		if strings.Contains(col.Name, ".") {
			return nil
		}
		name := prefix + strings.ToLower(col.Name)
		if _, exists := index[name]; exists {
			return nil
		}
		index[name] = i
	}
	return index
}

type rankedJoinOrder struct {
	side, column int
	desc         bool
	nulls        NullOrder
}

func buildRankedJoinOrder(order []OrderItem, projections []simpleProjection) []rankedJoinOrder {
	byName := make(map[string]simpleProjection, len(projections))
	for _, projection := range projections {
		if projection.colIdx < 0 || projection.altKey != "" {
			return nil
		}
		if _, duplicate := byName[projection.key]; duplicate {
			return nil
		}
		byName[projection.key] = projection
	}
	keys := make([]rankedJoinOrder, len(order))
	for i, item := range order {
		projection, ok := byName[strings.ToLower(item.Col)]
		if !ok {
			return nil
		}
		keys[i] = rankedJoinOrder{side: projection.side, column: projection.colIdx, desc: item.Desc, nulls: item.Nulls}
	}
	return keys
}

const maxRankedJoinRows = math.MaxUint32 + 1

// Each pair stores its left and right physical row positions in that order.
type rankedJoinMatch [2]uint32

type rankedJoinHeap struct {
	sources [2][][]any
	order   []rankedJoinOrder
	items   []rankedJoinMatch
}

func (h *rankedJoinHeap) compare(a, b rankedJoinMatch) int {
	for _, key := range h.order {
		rows := h.sources[key.side]
		if order := compareOrderedValueNulls(rows[a[key.side]][key.column], rows[b[key.side]][key.column], key.desc, key.nulls); order != 0 {
			return order
		}
	}
	// Break ties by the original left and right row positions, regardless
	// of the direction used to probe the left table.
	if order := cmp.Compare(a[0], b[0]); order != 0 {
		return order
	}
	return cmp.Compare(a[1], b[1])
}

func (h *rankedJoinHeap) Len() int           { return len(h.items) }
func (h *rankedJoinHeap) Less(i, j int) bool { return h.compare(h.items[i], h.items[j]) > 0 }
func (h *rankedJoinHeap) Swap(i, j int)      { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *rankedJoinHeap) Push(item any)      { h.items = append(h.items, item.(rankedJoinMatch)) }
func (h *rankedJoinHeap) Pop() any {
	last := len(h.items) - 1
	item := h.items[last]
	h.items = h.items[:last]
	return item
}

func executeRankedJoinPage(env ExecEnv, s *Select, plan *simpleJoinPlan, probe joinProbe, rightByKey *simpleJoinRightIndex, columns *ColumnarResultSet) (*ResultSet, error) {
	leftRows := probe.rows
	keep := boundedLimitRows(s.Limit, s.Offset, math.MaxInt)
	// Read sort keys from the stored rows and project only the final page.
	page := rankedJoinHeap{
		sources: [2][][]any{leftRows, rightByKey.rows},
		order:   plan.rankedOrder,
		items:   make([]rankedJoinMatch, 0, min(keep, 256)),
	}
	var probePhase *queryPhase
	if env.profile != nil {
		_, probePhase = startQueryPhase(env, "JOIN PROBE/TOP-N", "rank joined row positions")
	}
	first, step := 0, 1
	if key := plan.rankedOrder[0]; key.side == 0 {
		first, step = orderedScanDirection(leftRows, key.column, key.desc, key.nulls)
	}
	var matched int64
	for scanned := range len(leftRows) {
		if scanned&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				probePhase.finish(0)
				return nil, err
			}
		}
		i := first + step*scanned
		left := leftRows[i]
		if probe.filter != nil {
			match, err := probe.matches(left)
			if err != nil {
				probePhase.finish(0)
				return nil, err
			}
			if !match {
				continue
			}
		}
		key := left[plan.leftKey]
		if key == nil {
			continue
		}
		for rowID := rightByKey.lookup(key); rowID != 0; rowID = rightByKey.after(rowID) {
			if matched&255 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					probePhase.finish(0)
					return nil, err
				}
			}
			item := rankedJoinMatch{uint32(i), uint32(rowID - 1)}
			matched++
			if len(page.items) < keep {
				page.items = append(page.items, item)
				if len(page.items) == keep {
					heap.Init(&page)
				}
			} else if page.compare(item, page.items[0]) < 0 {
				page.items[0] = item
				heap.Fix(&page, 0)
			}
		}
	}
	probePhase.finish(matched)

	start := 0
	if s.Offset != nil {
		start = min(max(*s.Offset, 0), len(page.items))
	}
	if start < len(page.items) {
		var sortPhase *queryPhase
		if env.profile != nil {
			_, sortPhase = startQueryPhase(env, "SORT", "order retained join positions")
		}
		slices.SortFunc(page.items, page.compare)
		sortPhase.finish(int64(len(page.items)))
	}
	return projectRankedJoinPage(env, plan, columns, page.sources, page.items[start:])
}

func (p *simpleJoinPlan) orderedLeftWindow() (integerIndexWindow, bool) {
	first := p.rankedOrder[0]
	if first.side != 0 || len(p.left.Indexes) == 0 {
		return integerIndexWindow{}, false
	}
	var buf [4]int
	trailing := buf[:0]
	for _, key := range p.rankedOrder[1:] {
		if key.side != 0 || key.desc != first.desc {
			return integerIndexWindow{}, false
		}
		trailing = append(trailing, key.column)
	}
	return findIntegerIndexWindow(p.left, p.leftIndex, p.leftWhere, first.column, windowPage, trailing...)
}

// An ordered left index supplies the final ordering. Apply OFFSET and LIMIT
// to matching pairs, including each duplicate on the right, not to probes.
func executeIndexJoinPage(env ExecEnv, s *Select, plan *simpleJoinPlan, window integerIndexWindow, columns *ColumnarResultSet) (*ResultSet, error) {
	lookup, err := plan.rightRowsByKey(env.ctx)
	if err != nil {
		return nil, err
	}
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "JOIN INDEX PAGE", window.Index.Name)
	}
	skip := 0
	if s.Offset != nil {
		skip = max(*s.Offset, 0)
	}
	items := make([]rankedJoinMatch, 0, min(*s.Limit, 256))
	var matched int64
	err = window.visitMatches(env.ctx, plan.left, plan.rankedOrder[0].desc, func(id int) (bool, error) {
		key := plan.left.Rows[id][plan.leftKey]
		if key == nil {
			return true, nil
		}
		for pos := lookup.lookup(key); pos != 0; pos = lookup.after(pos) {
			if matched&255 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return false, err
				}
			}
			matched++
			if skip > 0 {
				skip--
				continue
			}
			items = append(items, rankedJoinMatch{uint32(id), uint32(pos - 1)})
			if len(items) == *s.Limit {
				return false, nil
			}
		}
		return true, nil
	})
	phase.finish(matched)
	if err != nil {
		return nil, err
	}
	return projectRankedJoinPage(env, plan, columns, [2][][]any{plan.left.Rows, lookup.rows}, items)
}

func projectRankedJoinPage(env ExecEnv, plan *simpleJoinPlan, columns *ColumnarResultSet, sources [2][][]any, items []rankedJoinMatch) (*ResultSet, error) {
	count := len(items)
	var result *ResultSet
	if columns == nil {
		result = &ResultSet{Cols: plan.outputCols, Rows: make([]Row, 0, count)}
	} else {
		*columns = newColumnarResult(plan.outputCols, count)
	}
	if count == 0 {
		return result, nil
	}
	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "materialize ordered join page")
	}
	for i, item := range items {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				projectPhase.finish(0)
				return nil, err
			}
		}
		left, right := sources[0][item[0]], sources[1][item[1]]
		if columns != nil {
			// Ranked plans have direct projections with unique output names.
			appendDirectJoinColumns(plan.projs, [2][]any{left, right}, columns)
			continue
		}
		row, err := projectJoinRawRow(plan, left, right)
		if err != nil {
			projectPhase.finish(0)
			return nil, err
		}
		result.Rows = append(result.Rows, row)
	}
	if columns != nil {
		columns.RowCount = count
	}
	projectPhase.finish(int64(count))
	return result, nil
}
