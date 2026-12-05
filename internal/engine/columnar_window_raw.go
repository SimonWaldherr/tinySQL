package engine

import (
	"cmp"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type rawWindowPlan struct {
	columns      []int // source position for each output, including the metric input
	partition    int   // -1 for a single partition
	orderColumns []int
}

// executeRawWindowColumns skips row maps for a single ROWS SUM or AVG and
// direct column projections from a physical table. The usual window evaluator
// also handles arbitrary expressions, filters and numeric representations.
func executeRawWindowColumns(env ExecEnv, s *Select, out *ColumnarResultSet) (bool, error) {
	if s.Where != nil || len(s.Joins) != 0 || s.From.Subquery != nil || s.From.TableFunc != nil || s.From.Table == "" {
		return false, nil
	}
	source := strings.ToLower(s.From.Table)
	if strings.HasPrefix(source, "catalog.") || strings.HasPrefix(source, "sys.") || isSQLiteSchemaTable(source) {
		return false, nil
	}
	metric, function := findRawWindowTotal(s.Projs)
	if function == nil {
		return false, nil
	}
	table, err := env.db.Get(env.tenant, s.From.Table)
	if err != nil || len(table.Rows) == 0 {
		return false, nil
	}
	plan, ok := bindRawWindow(s, table, metric, function)
	if !ok {
		return false, nil
	}
	names, orderColumns := windowOutputLayout(s)
	if names == nil {
		return false, nil
	}
	rows := table.Rows
	input := plan.columns[metric]
	for i, row := range rows {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return true, err
			}
		}
		if len(row) != len(table.Cols) {
			return false, nil
		}
		switch row[input].(type) {
		case nil, int, int64, float64:
		default:
			return false, nil
		}
		if plan.partition >= 0 {
			if _, ok := row[plan.partition].(string); !ok {
				return false, nil
			}
		}
	}
	partitionKey := func(row int) string {
		if plan.partition < 0 {
			return ""
		}
		return rows[row][plan.partition].(string)
	}
	order := function.Over.OrderBy
	comparePositions := func(a, b int) int {
		if c := cmp.Compare(partitionKey(a), partitionKey(b)); c != 0 {
			return c
		}
		for i, item := range order {
			col := plan.orderColumns[i]
			if c := compareOrderedValueNulls(rows[a][col], rows[b][col], item.Desc, item.Nulls); c != 0 {
				return c
			}
		}
		return cmp.Compare(a, b) // Frame positions use encounter order for peers.
	}
	var positions []int
	firstUnordered := 1
	for firstUnordered < len(rows) && comparePositions(firstUnordered-1, firstUnordered) <= 0 {
		firstUnordered++
	}
	if firstUnordered < len(rows) {
		positions = make([]int, len(rows))
		for i := range positions {
			positions[i] = i
		}
		slices.SortFunc(positions, comparePositions)
	}
	rowAt := func(i int) int {
		if positions == nil {
			return i
		}
		return positions[i]
	}

	metricValues := make([]any, len(rows))
	for start := 0; start < len(rows); {
		key := partitionKey(rowAt(start))
		end := start + 1
		for end < len(rows) && partitionKey(rowAt(end)) == key {
			end++
		}
		size := end - start
		totals, err := buildWindowNumericTotals(env.ctx, size, func(i int) (any, bool) {
			return rows[rowAt(start+i)][input], true
		})
		if err != nil {
			return true, err
		}
		if totals.integer == nil && totals.real == nil {
			return false, nil
		}
		for i := range size {
			if i&63 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return true, err
				}
			}
			lo, hi := rowsWindowBounds(i, size, function.Over.Frame)
			value, err := totals.result(env.ctx, lo, hi, function.Name)
			if err != nil {
				return true, err
			}
			metricValues[rowAt(start+i)] = value
		}
		start = end
	}
	result := ColumnarResultSet{Cols: names, Values: make([][]any, len(names)), RowCount: len(rows)}
	result.Values[metric] = metricValues
	for i, col := range plan.columns {
		if i == metric {
			continue
		}
		values := make([]any, len(rows))
		for j, row := range rows {
			if j&1023 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return true, err
				}
			}
			values[j] = row[col]
		}
		result.Values[i] = values
	}
	orderWindowColumns(env, result, orderColumns, s.OrderBy)
	*out = result
	return true, nil
}

func bindRawWindow(s *Select, table *storage.Table, metric int, function *FuncCall) (rawWindowPlan, bool) {
	keys := newTableRowKeys(table.Cols, strings.ToLower(aliasOr(s.From))+".")
	byName := make(map[string]int, len(table.Cols)*2)
	for i, name := range keys.key {
		byName[name] = i
		byName[keys.prefix[i]] = i
	}
	if len(byName) != 2*len(table.Cols) {
		return rawWindowPlan{}, false
	}
	bindRef := func(expr Expr) (int, bool) {
		ref, ok := expr.(*VarRef)
		if !ok {
			return 0, false
		}
		key := ref.Lower
		if key == "" {
			key = strings.ToLower(ref.Name)
		}
		pos, ok := byName[key]
		return pos, ok
	}
	plan := rawWindowPlan{columns: make([]int, len(s.Projs)), partition: -1}
	for i, projection := range s.Projs {
		expr := projection.Expr
		if i == metric {
			expr = function.Args[0]
		}
		col, ok := bindRef(expr)
		if !ok {
			return rawWindowPlan{}, false
		}
		plan.columns[i] = col
	}
	over := function.Over
	if len(over.PartitionBy) != 0 {
		var ok bool
		plan.partition, ok = bindRef(over.PartitionBy[0])
		if !ok {
			return rawWindowPlan{}, false
		}
	}
	plan.orderColumns = make([]int, len(over.OrderBy))
	for i, item := range over.OrderBy {
		col, ok := byName[strings.ToLower(item.Col)]
		if !ok {
			return rawWindowPlan{}, false
		}
		plan.orderColumns[i] = col
	}
	return plan, true
}

func findRawWindowTotal(projections []SelectItem) (int, *FuncCall) {
	var function *FuncCall
	var metric int
	for i, projection := range projections {
		switch ex := projection.Expr.(type) {
		case *VarRef:
		case *FuncCall:
			over := ex.Over
			if function != nil || (ex.Name != "AVG" && ex.Name != "SUM") || ex.Distinct || ex.Star ||
				ex.Filter != nil || len(ex.Args) != 1 || over == nil || len(over.PartitionBy) > 1 || over.Frame == nil ||
				over.Frame.Mode != "ROWS" || over.Frame.StartValue < 0 || over.Frame.EndValue < 0 {
				return 0, nil
			}
			if _, ok := ex.Args[0].(*VarRef); !ok {
				return 0, nil
			}
			metric, function = i, ex
		default:
			return 0, nil
		}
	}
	return metric, function
}
