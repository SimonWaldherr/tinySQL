package engine

import (
	"math"
	"sort"
	"strings"
)

type orderedUnionTerm struct {
	rows         [][]any
	end          int // exclusive encounter position across all terms
	width        int
	cols         []string
	projections  []int
	orderColumns []int
}

// Select a small ordered UNION ALL page from physical tables without
// projecting or aligning every row. Each heap item retains its encounter
// position, which also identifies the source row to project.
func executeOrderedUnionAllPage(env ExecEnv, s *Select) (*ResultSet, bool, error) {
	union := s.Union
	if union == nil || union.Type != UnionAll || len(s.OrderBy) == 0 ||
		s.Limit == nil || *s.Limit <= 0 || env.triggerRow != nil || env.db.IsRBACEnabled() {
		return nil, false, nil
	}
	left := *s
	left.Union, left.OrderBy, left.Limit, left.Offset = nil, nil, nil, nil
	first, ok := bindOrderedUnionTerm(env, &left)
	if !ok {
		return nil, false, nil
	}
	rowCount := len(first.rows)
	first.end = rowCount
	terms := make([]orderedUnionTerm, 1, 2)
	terms[0] = first
	for clause := union; clause != nil; clause = clause.Next {
		if clause.Type != UnionAll {
			return nil, false, nil
		}
		bound, ok := bindOrderedUnionTerm(env, clause.Right)
		if !ok || len(first.cols) != len(bound.cols) || rowCount > math.MaxInt-len(bound.rows) {
			return nil, false, nil
		}
		if sameSetOperationColumns(first.cols, bound.cols) {
			// EqualFold can match aliases with different lowercase row keys.
			// The materialized path retains those original right-side keys.
			for i, col := range first.cols {
				if key := strings.ToLower(col); key != strings.ToLower(bound.cols[i]) {
					return nil, false, nil
				}
			}
		}
		rowCount += len(bound.rows)
		bound.end = rowCount
		terms = append(terms, bound)
	}
	start := 0
	if s.Offset != nil {
		start = max(0, *s.Offset)
	}
	keep := boundedLimitRows(s.Limit, s.Offset, rowCount)
	if start >= keep || keep > rowCount/2 {
		return nil, false, nil
	}

	aliases := make(map[string]string, len(terms[0].cols))
	for _, term := range terms {
		addCompoundOrderAliases(aliases, term.cols, terms[0].cols)
	}
	order, err := resolveCompoundOrderBy(s.OrderBy, aliases)
	if err != nil {
		return nil, false, nil
	}
	positions := make(map[string]int, len(terms[0].cols))
	for i, col := range terms[0].cols {
		positions[col] = i
	}
	for i := range terms {
		terms[i].orderColumns = make([]int, len(order))
		for j, key := range order {
			terms[i].orderColumns[j] = terms[i].projections[positions[key.Col]]
		}
	}

	_, phase := startQueryPhase(env, "SET OPERATION", "bounded UNION ALL page")
	result, used, err := scanOrderedUnionAllPage(env, terms, order, start, keep)
	phase.finish(profileResultRows(result))
	return result, used, err
}

func bindOrderedUnionTerm(env ExecEnv, term *Select) (orderedUnionTerm, bool) {
	if term == nil || !simpleSelectEligible(term) || term.Distinct || term.Where != nil ||
		len(term.OrderBy) != 0 || term.Limit != nil || term.Offset != nil || len(term.Projs) == 0 ||
		selectReferencesCTE(env, term) || isCatalogViewSource(env, term.From.Table) {
		return orderedUnionTerm{}, false
	}
	table, err := env.db.Get(env.tenant, term.From.Table)
	if err != nil {
		return orderedUnionTerm{}, false
	}
	alias := strings.ToLower(aliasOr(term.From))
	index := rankedJoinColumnIndex(table, alias)
	if index == nil {
		return orderedUnionTerm{}, false
	}
	bound := orderedUnionTerm{rows: table.Rows, width: len(table.Cols), cols: make([]string, len(term.Projs)), projections: make([]int, len(term.Projs))}
	names := make(map[string]struct{}, len(term.Projs))
	for i, item := range term.Projs {
		ref, ok := item.Expr.(*VarRef)
		if !ok || item.Star {
			return orderedUnionTerm{}, false
		}
		key := strings.ToLower(ref.Name)
		if ref.Lower != "" && ref.Lower != key {
			return orderedUnionTerm{}, false
		}
		if !strings.Contains(key, ".") {
			key = alias + "." + key
		}
		column, ok := index[key]
		if !ok {
			return orderedUnionTerm{}, false
		}
		name := projName(item, i)
		lower := strings.ToLower(name)
		if _, duplicate := names[lower]; duplicate {
			return orderedUnionTerm{}, false
		}
		names[lower] = struct{}{}
		bound.cols[i] = name
		bound.projections[i] = column
	}
	return bound, true
}

func scanOrderedUnionAllPage(env ExecEnv, terms []orderedUnionTerm, order []OrderItem, start, keep int) (*ResultSet, bool, error) {
	top := orderedValueRowHeap{orderBy: order, items: make([]orderedValueRow, 0, keep)}
	keyArena := make([]any, 0, min(keep+1, rawKeyArenaChunkRows)*len(order))
	var reusableKeys []any
	leading := order[0]
	for _, term := range terms {
		base := term.end - len(term.rows)
		first, step := orderedScanDirection(term.rows, term.orderColumns[0], leading.Desc, leading.Nulls)
		for scanned := range len(term.rows) {
			if scanned&(setOperationContextBatchRows-1) == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return nil, true, err
				}
			}
			i := first + step*scanned
			row := term.rows[i]
			if len(row) < term.width {
				return nil, false, nil
			}
			keys := reusableKeys
			if keys == nil {
				keyArena, keys = reserveKeySlots(keyArena, len(order))
			}
			for j, col := range term.orderColumns {
				keys[j] = row[col]
			}
			reusableKeys = top.pushBounded(orderedValueRow{keys: keys, idx: base + i}, keep)
		}
	}
	sort.Sort(orderedValueRowsAsc{orderBy: order, items: top.items})
	cols := terms[0].cols
	keys := setOperationColumnKeys(cols)
	result := &ResultSet{Cols: cols, Rows: make([]Row, 0, keep-start)}
	for _, item := range top.items[start:] {
		source := sort.Search(len(terms), func(i int) bool { return item.idx < terms[i].end })
		term := &terms[source]
		raw := term.rows[item.idx-(term.end-len(term.rows))]
		row := make(Row, len(keys))
		for i, key := range keys {
			row[key] = raw[term.projections[i]]
		}
		result.Rows = append(result.Rows, row)
	}
	return result, true, nil
}
