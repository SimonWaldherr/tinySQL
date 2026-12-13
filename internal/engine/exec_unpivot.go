package engine

import (
	"fmt"
	"sort"
	"strings"
)

// Bind the list in written order, retaining the remaining columns once.
type unpivotLayout struct {
	names          []string
	keep, measures []int
}

func (u *UnpivotClause) bind(source []string) (unpivotLayout, error) {
	var layout unpivotLayout
	if len(u.Columns) == 0 {
		return layout, fmt.Errorf("UNPIVOT: empty column list")
	}
	positions := make(map[string]int, len(source))
	for i, name := range source {
		key := strings.ToLower(name)
		if _, ok := positions[key]; ok {
			return layout, fmt.Errorf("UNPIVOT: ambiguous column %q", name)
		}
		positions[key] = i
	}
	selected := make([]bool, len(source))
	for _, col := range u.Columns {
		pos, ok := positions[col.Column]
		if !ok {
			return layout, fmt.Errorf("UNPIVOT: unknown column %q", col.Column)
		}
		if selected[pos] {
			return layout, fmt.Errorf("UNPIVOT: duplicate column %q", col.Column)
		}
		selected[pos] = true
		layout.measures = append(layout.measures, pos)
	}
	for i, name := range source {
		if selected[i] {
			continue
		}
		key := strings.ToLower(name)
		if key == u.Value || key == u.Name {
			return layout, fmt.Errorf("UNPIVOT: output column %q already exists", key)
		}
		layout.names = append(layout.names, key)
		layout.keep = append(layout.keep, i)
	}
	layout.names = append(layout.names, u.Name, u.Value)
	return layout, nil
}

// Only plain projections can apply OFFSET and LIMIT during expansion.
// Other queries pass expanded rows to the usual filter, grouping and sort.
func (l unpivotLayout) projection(s *Select) ([]string, []int, bool) {
	if s.Distinct || len(s.DistinctOn) > 0 || len(s.GroupBy) > 0 || s.Having != nil || len(s.Joins) > 0 || len(s.OrderBy) > 0 || s.Union != nil || s.Pivot != nil {
		return nil, nil, false
	}
	positions := make(map[string]int, len(l.names))
	for i, name := range l.names {
		positions[name] = i
	}
	var names []string
	if len(s.Projs) == 1 && s.Projs[0].Star {
		names = append(names, l.names...)
		sort.Strings(names)
	} else {
		for _, item := range s.Projs {
			ref, ok := item.Expr.(*VarRef)
			if !ok || item.Alias != "" || strings.Contains(ref.Name, ".") {
				return nil, nil, false
			}
			names = append(names, strings.ToLower(ref.Name))
		}
	}
	var indices []int
	for _, name := range names {
		pos, ok := positions[name]
		if !ok {
			return nil, nil, false
		}
		delete(positions, name)
		indices = append(indices, pos)
	}
	return names, indices, true
}

// A predicate on the label alone has the same result for every input
// row. Keep the original measure order, including repeated labels.
func (l *unpivotLayout) selectLabels(u *UnpivotClause, where Expr, labels []any) ([]any, bool) {
	expr, ok := resolveRowReferences(where, func(name string) (string, bool) {
		return u.Name, name == u.Name || name == u.Alias+"."+u.Name
	})
	if !ok {
		return labels, false
	}
	filter := buildRowWhereFilter(expr)
	if filter == nil {
		return labels, false
	}
	row := make(Row, 1)
	var selected []int
	for i, label := range labels {
		row[u.Name] = label
		match, err := filter(row)
		if err != nil {
			// A measure with only NULLs might never be evaluated.
			return labels, false
		}
		if match == tvTrue {
			selected = append(selected, i)
		}
	}
	for i, index := range selected {
		l.measures[i], labels[i] = l.measures[index], labels[index]
	}
	l.measures = l.measures[:len(selected)]
	return labels[:len(selected)], true
}

func executeUnpivot(env ExecEnv, s *Select, physical bool, columns *ColumnarResultSet) (*ResultSet, bool, error) {
	u := s.Unpivot
	var source []string
	var stored [][]any
	var rows []Row
	if physical && s.From.Table != "" && s.From.TableFunc == nil && !isCatalogOrSysTableRef(s.From.Table) && !isSQLiteSchemaTable(s.From.Table) {
		if table, err := env.db.Get(env.tenant, s.From.Table); err == nil {
			for _, col := range table.Cols {
				source = append(source, strings.ToLower(col.Name))
			}
			stored = table.Rows
		}
	}
	// A CTE already owns materialized rows. Avoid building a qualified
	// copy of the entire result, especially for small output pages.
	if cte := env.ctes[strings.ToLower(s.From.Table)]; cte != nil && s.From.Table != "" && env.applyOuter == nil {
		if names, ok := cteStarColumns(cte.Cols); ok {
			source, rows = names, cte.Rows
		}
	}
	if source == nil {
		var err error
		rows, err = resolveFromClause(env, env, s)
		if err != nil {
			return nil, false, err
		}
		if len(rows) > 0 {
			for name := range rows[0] {
				if !strings.Contains(name, ".") {
					source = append(source, name)
				}
			}
			sort.Strings(source)
		} else {
			source, err = emptySourceColumns(env, s.From, true)
			if err != nil {
				return nil, false, err
			}
		}
	}
	layout, err := u.bind(source)
	if err != nil {
		return nil, false, err
	}
	names, indices, direct := layout.projection(s)
	labels := make([]any, len(u.Columns))
	for i, col := range u.Columns {
		labels[i] = col.Label
	}
	var filter func([]any) (bool, error)
	if direct && s.Where != nil {
		direct = env.applyOuter == nil && env.triggerRow == nil
		if direct {
			labels, direct = layout.selectLabels(u, s.Where, labels)
			if !direct {
				positions := make(map[string]int, len(layout.names)*2)
				for i, name := range layout.names {
					positions[name] = i
					positions[u.Alias+"."+name] = i
				}
				filter = reshapeFilter(positions, s.Where)
				direct = filter != nil
			}
		}
	}
	skip, limit := 0, -1
	var qualified []string
	if direct {
		if s.Offset != nil {
			skip = *s.Offset
		}
		if s.Limit != nil {
			limit = *s.Limit
		}
	} else {
		columns = nil
		names = layout.names
		indices = nil
		for i, name := range names {
			indices = append(indices, i)
			qualified = append(qualified, u.Alias+"."+name)
		}
	}
	// Bound speculative allocation for sparse inputs. With INCLUDE NULLS
	// each source row contributes exactly one result per measure.
	n, width := max(len(stored), len(rows)), len(layout.measures)
	start := 0
	if width == 0 {
		if columns != nil {
			*columns = newColumnarResult(names, 0)
			return nil, true, nil
		}
		return &ResultSet{Cols: names, Rows: []Row{}}, true, nil
	}
	if filter == nil && u.IncludeNulls && skip > 0 {
		start = min(n, skip/width)
		skip %= width
	}
	capacity := 65536 / max(1, len(names))
	if n-start <= capacity/width {
		capacity = max(0, (n-start)*width-max(0, skip))
	}
	if limit >= 0 {
		capacity = min(capacity, limit)
	}
	out := &ResultSet{Cols: names}
	if columns != nil {
		*columns = newColumnarResult(names, capacity)
	} else {
		out.Rows = make([]Row, 0, capacity)
	}
	// Reuse a single pair of scratch rows. Only the label and value change
	// between consecutive measures of one input row.
	raw := make([]any, len(source))
	values := make([]any, len(layout.names))
	for i := start; i < n && (limit != 0 || filter != nil); i++ {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, false, err
			}
		}
		if stored != nil {
			raw = stored[i]
			if len(raw) < len(source) {
				return nil, false, fmt.Errorf("UNPIVOT: row %d has %d values for %d columns", i, len(raw), len(source))
			}
		} else {
			for j, name := range source {
				raw[j] = rows[i][name]
			}
		}
		for j, pos := range layout.keep {
			values[j] = raw[pos]
		}
		for j, pos := range layout.measures {
			if limit == 0 && filter == nil {
				break
			}
			if raw[pos] == nil && !u.IncludeNulls {
				continue
			}
			values[len(layout.keep)], values[len(layout.keep)+1] = labels[j], raw[pos]
			if filter != nil {
				// WHERE precedes pagination. Later comparisons can still
				// report type errors after the requested page is full.
				match, err := filter(values)
				if err != nil {
					return nil, false, err
				}
				if !match || limit == 0 {
					continue
				}
			}
			if skip > 0 {
				skip--
				continue
			}
			if columns != nil {
				for k, index := range indices {
					columns.Values[k] = append(columns.Values[k], values[index])
				}
				columns.RowCount++
			} else {
				row := make(Row, len(names)+len(qualified))
				for k, index := range indices {
					row[names[k]] = values[index]
					if !direct {
						row[qualified[k]] = values[index]
					}
				}
				out.Rows = append(out.Rows, row)
			}
			if limit > 0 {
				limit--
			}
		}
	}
	if columns != nil {
		return nil, true, nil
	}
	return out, direct, nil
}
