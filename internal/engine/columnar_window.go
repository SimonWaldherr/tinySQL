package engine

import (
	"cmp"
	"slices"
	"strings"
)

// SelectForWindowColumns reports whether an unpaged window query can project
// directly into result columns. Column names and ordering are checked at execution.
func SelectForWindowColumns(s *Select) bool {
	if s == nil || s.Limit != nil || s.Offset != nil || s.Union != nil || s.reshapesRows() ||
		s.Distinct || len(s.DistinctOn) != 0 || len(s.GroupBy) != 0 || s.Having != nil {
		return false
	}
	for _, projection := range s.Projs {
		if projection.Star {
			return false
		}
	}
	return anyWindowInSelect(s.Projs)
}

func windowOutputLayout(s *Select) (names []string, orderColumns []int) {
	names = make([]string, len(s.Projs))
	byName := make(map[string]int, len(names))
	for i, projection := range s.Projs {
		names[i] = projName(projection, i)
		key := strings.ToLower(names[i])
		if _, exists := byName[key]; exists {
			return nil, nil // The row projection resolves duplicate aliases.
		}
		byName[key] = i
	}
	orderColumns = make([]int, len(s.OrderBy))
	for i, item := range s.OrderBy {
		column, exists := byName[strings.ToLower(item.Col)]
		if !exists {
			return nil, nil // The row projection resolves hidden source keys.
		}
		orderColumns[i] = column
	}
	return names, orderColumns
}

func projectWindowColumns(env ExecEnv, s *Select, rows []Row, out *ColumnarResultSet) (bool, error) {
	if len(rows) == 0 {
		return false, nil
	}
	names, orderColumns := windowOutputLayout(s)
	if names == nil {
		return false, nil
	}
	projectEnv, phase := startQueryPhase(env, "PROJECT", "expressions and window functions")
	projectEnv.windowRows = rows
	projectEnv.windowPartitions = newWindowPartitionCache()
	result := newColumnarResult(names, len(rows))
	for i, row := range rows {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				phase.finish(0)
				return true, err
			}
		}
		projectEnv.windowIndex = i
		for j, projection := range s.Projs {
			value, err := evalExpr(projectEnv, projection.Expr, row)
			if err != nil {
				phase.finish(0)
				return true, err
			}
			result.Values[j] = append(result.Values[j], value)
		}
	}
	result.RowCount = len(rows)
	phase.finish(int64(result.RowCount))
	orderWindowColumns(env, result, orderColumns, s.OrderBy)
	*out = result
	return true, nil
}

func orderWindowColumns(env ExecEnv, result ColumnarResultSet, orderColumns []int, orderBy []OrderItem) {
	if len(orderColumns) == 0 {
		return
	}
	_, phase := startQueryPhase(env, "SORT", "ORDER BY")
	sortWindowColumns(result, orderColumns, orderBy)
	phase.finish(int64(result.RowCount))
}

func sortWindowColumns(result ColumnarResultSet, orderColumns []int, orderBy []OrderItem) {
	comparePositions := func(a, b int) int {
		for i, item := range orderBy {
			values := result.Values[orderColumns[i]]
			if c := compareOrderedValueNulls(values[a], values[b], item.Desc, item.Nulls); c != 0 {
				return c
			}
		}
		return cmp.Compare(a, b) // Preserve input order for equal keys.
	}
	i := 1
	for i < result.RowCount && comparePositions(i-1, i) <= 0 {
		i++
	}
	if i >= result.RowCount {
		return
	}
	positions := make([]int, result.RowCount)
	for i := range positions {
		positions[i] = i
	}
	slices.SortFunc(positions, comparePositions)
	scratch := make([]any, result.RowCount)
	for _, values := range result.Values {
		for i, pos := range positions {
			scratch[i] = values[pos]
		}
		copy(values, scratch)
	}
}
