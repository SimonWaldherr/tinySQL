package engine

import (
	"math"
	"sort"
	"strings"
)

type orderedUnionTerm struct {
	rows         [][]any
	width        int
	cols         []string
	projections  []int
	orderColumns []int
}

// Select a small ordered UNION ALL page from two physical tables without
// projecting or aligning every row. Each heap item retains its encounter
// position, which also identifies the source row to project.
func executeOrderedUnionAllPage(env ExecEnv, s *Select) (*ResultSet, bool, error) {
	union := s.Union
	if union == nil || union.Type != UnionAll || union.Next != nil || len(s.OrderBy) == 0 ||
		s.Limit == nil || *s.Limit <= 0 || env.triggerRow != nil || env.db.IsRBACEnabled() {
		return nil, false, nil
	}
	left := *s
	left.Union, left.OrderBy, left.Limit, left.Offset = nil, nil, nil, nil
	var terms [2]orderedUnionTerm
	for i, term := range [2]*Select{&left, union.Right} {
		bound, ok := bindOrderedUnionTerm(env, term)
		if !ok {
			return nil, false, nil
		}
		terms[i] = bound
	}
	if len(terms[0].cols) != len(terms[1].cols) || len(terms[0].rows) > math.MaxInt-len(terms[1].rows) {
		return nil, false, nil
	}
	if sameSetOperationColumns(terms[0].cols, terms[1].cols) {
		// EqualFold can match Unicode aliases with different lowercase row
		// keys. The materialized path retains the original right-side keys.
		for i, col := range terms[0].cols {
			if strings.ToLower(col) != strings.ToLower(terms[1].cols[i]) {
				return nil, false, nil
			}
		}
	}
	rowCount := len(terms[0].rows) + len(terms[1].rows)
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

func scanOrderedUnionAllPage(env ExecEnv, terms [2]orderedUnionTerm, order []OrderItem, start, keep int) (*ResultSet, bool, error) {
	top := orderedValueRowHeap{orderBy: order, items: make([]orderedValueRow, 0, keep)}
	keyArena := make([]any, 0, min(keep+1, rawKeyArenaChunkRows)*len(order))
	var reusableKeys []any
	base := 0
	for _, term := range terms {
		for i, row := range term.rows {
			if i&(setOperationContextBatchRows-1) == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return nil, true, err
				}
			}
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
		base += len(term.rows)
	}
	sort.Sort(orderedValueRowsAsc{orderBy: order, items: top.items})
	cols := terms[0].cols
	keys := setOperationColumnKeys(cols)
	result := &ResultSet{Cols: cols, Rows: make([]Row, 0, keep-start)}
	leftCount := len(terms[0].rows)
	for _, item := range top.items[start:] {
		term, index := &terms[0], item.idx
		if index >= leftCount {
			term, index = &terms[1], index-leftCount
		}
		raw := term.rows[index]
		row := make(Row, len(keys))
		for i, key := range keys {
			row[key] = raw[term.projections[i]]
		}
		result.Rows = append(result.Rows, row)
	}
	return result, true, nil
}
