package engine

import (
	"context"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const maxIndexChoices = 64

// Random probes cost more than sequential reads. Use this ratio to bound
// both list lookups and selective probes into the other side of a join.
const rowsPerIndexProbe = 16

// selectIndexChoices handles a bounded OR/IN term, optionally inside AND.
// Every alternative must have a safe index seek. The complete WHERE remains
// the residual, so these row IDs are only a candidate superset.
func selectIndexChoices(ctx context.Context, table *storage.Table, colIndex map[string]int, where Expr) ([]int, bool, error) {
	if binary, ok := where.(*Binary); ok && binary.Op == "AND" {
		rows, found, err := selectIndexChoices(ctx, table, colIndex, binary.Left)
		if found || err != nil {
			return rows, found, err
		}
		return selectIndexChoices(ctx, table, colIndex, binary.Right)
	}
	switch ex := where.(type) {
	case *InExpr:
		return selectInIndexRows(ctx, table, colIndex, ex)
	case *Binary:
		if ex.Op != "OR" {
			return nil, false, nil
		}
	default:
		return nil, false, nil
	}
	choices := make([]*Binary, 0, 4)
	if !collectIndexChoices(where, &choices) {
		return nil, false, nil
	}
	// Broad unions lose to a scan and needlessly allocate large row-ID arrays.
	// Keep enough headroom for small tables and cap work for selective queries.
	maxRows := max(64, len(table.Rows)/4)
	rows := make([]int, 0, min(16, maxRows))
	for _, choice := range choices {
		ref, ok := choice.Left.(*VarRef)
		if !ok {
			ref = choice.Right.(*VarRef)
		}
		if _, known := colIndex[strings.ToLower(ref.Name)]; !known {
			return nil, false, nil // preserve unknown-column errors, even for NULL
		}
		// x = NULL cannot be true, even within OR. Dropping this alternative
		// does not turn unknown into true: the original residual still runs.
		if lit, ok := choice.Left.(*Literal); ok && lit.Val == nil {
			continue
		}
		if lit, ok := choice.Right.(*Literal); ok && lit.Val == nil {
			continue
		}
		var candidates []int
		if idx, values, _ := selectSecondaryIndex(table, colIndex, choice); idx != nil {
			// A prefix may fan out into many rows before a union budget can be
			// checked. Keep this path to complete point keys; other shapes scan.
			if len(values) != len(idx.Columns) {
				return nil, false, nil
			}
			var err error
			candidates, err = table.LookupSecondaryIndexPoint(idx, values)
			if err != nil {
				return nil, false, err
			}
		} else {
			var err error
			candidates, _, _, err = selectConstraintIndex(ctx, table, colIndex, choice, nil)
			if err != nil {
				return nil, false, err
			}
			if candidates == nil {
				return nil, false, nil
			}
		}
		if len(candidates) > maxRows-len(rows) {
			return nil, false, nil
		}
		rows = append(rows, candidates...)
	}
	slices.Sort(rows)
	rows = slices.Compact(rows)
	return rows, true, nil
}

// A warm PRIMARY KEY or UNIQUE hash answers a positive list of text keys
// without encoding each key for the secondary index. Only use it when the
// stored cells match exactly and the entire predicate is covered.
func warmTextKeyRows(ctx context.Context, table *storage.Table, columns map[string]int, in *InExpr) ([]int, error) {
	ref, ok := in.Expr.(*VarRef)
	if !ok || in.Negate || in.Subquery || len(in.Values) > max(maxIndexChoices, len(table.Rows)/rowsPerIndexProbe) {
		return nil, nil
	}
	pos, ok := columns[strings.ToLower(ref.Name)]
	if !ok {
		return nil, nil
	}
	col := table.Cols[pos]
	if !dmlTextColumn(col) || (col.Constraint != storage.PrimaryKey && col.Constraint != storage.Unique) {
		return nil, nil
	}
	hash := currentConstraintIndex(table, pos)
	if hash == nil {
		return nil, nil
	}
	ids := make([]int, 0, len(in.Values))
	for i, item := range in.Values {
		if i&255 == 255 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		lit, ok := item.(*Literal)
		if !ok {
			return nil, nil
		}
		if lit.Val == nil {
			continue
		}
		if _, ok := lit.Val.(string); !ok {
			return nil, nil
		}
		if id, found := hash.get(lit.Val); found {
			if !exactTextKey(table, id, pos, lit.Val) {
				return nil, nil
			}
			ids = append(ids, id)
		}
	}
	// Match table order and emit repeated keys just once.
	slices.Sort(ids)
	return slices.Compact(ids), nil
}

func exactTextKey(table *storage.Table, id, col int, key any) bool {
	return id >= 0 && id < len(table.Rows) && col < len(table.Rows[id]) && table.Rows[id][col] == key
}

// A single IN list needs one index selection, regardless of its length.
// Avoid expanding it into an OR tree or planning a separate seek for each ID.
func selectInIndexRows(ctx context.Context, table *storage.Table, columns map[string]int, in *InExpr) ([]int, bool, error) {
	ref, ok := in.Expr.(*VarRef)
	if !ok || in.Negate || in.Subquery {
		return nil, false, nil
	}
	pos, ok := columns[strings.ToLower(ref.Name)]
	if !ok {
		return nil, false, nil
	}
	return selectLiteralIndexRows(ctx, table, pos, in.Values)
}

func selectLiteralIndexRows(ctx context.Context, table *storage.Table, pos int, values []Expr) ([]int, bool, error) {
	// Keep the existing allowance for short lists on small tables.
	if pos < 0 || pos >= len(table.Cols) || len(values) > max(maxIndexChoices, len(table.Rows)/rowsPerIndexProbe) {
		return nil, false, nil
	}
	var idx *storage.SecondaryIndex
	for _, candidate := range table.Indexes {
		if candidate == nil || candidate.Filter != storage.IndexAll || len(candidate.Columns) != 1 {
			continue
		}
		if col, err := table.ColIndex(candidate.Columns[0]); err == nil && col == pos &&
			(idx == nil || candidate.Name < idx.Name) {
			idx = candidate
		}
	}
	constraint := table.Cols[pos].Constraint
	if idx == nil && constraint != storage.PrimaryKey && constraint != storage.Unique {
		return nil, false, nil
	}

	// Do not run a table-wide numeric encoding check per key. A mixed
	// secondary index cannot answer the whole list with integer seeks.
	numeric := false
	integersOnly := true
	for _, item := range values {
		lit, ok := item.(*Literal)
		if !ok {
			return nil, false, nil
		}
		switch v := lit.Val.(type) {
		case nil:
		case string, bool:
			integersOnly = false
		case int, int64:
			numeric = true
		case float64:
			integersOnly = false
			if !(v > -0x1p53 && v < 0x1p53 && float64(int64(v)) == v) {
				return nil, false, nil
			}
			numeric = true
		default:
			return nil, false, nil
		}
	}
	if idx != nil && numeric && numericColumnHasFloat(table, pos) {
		return nil, false, nil
	}
	var hash *constraintIndexEntry
	ordered := false
	if idx == nil && numeric && integersOnly {
		var err error
		hash, ordered, err = integerKeyIndex(ctx, table, pos)
		if err != nil {
			return nil, false, err
		}
	}
	maxRows := max(maxIndexChoices, len(table.Rows)/4)
	rows := make([]int, 0, len(values))
	var scratch [4]int
	for i, item := range values {
		if i&255 == 255 {
			if err := checkCtx(ctx); err != nil {
				return nil, false, err
			}
		}
		key := item.(*Literal).Val
		if key == nil {
			continue
		}
		if ordered {
			value, _ := integerOperand(key)
			if id, found := orderedIntegerPosition(table.Rows, pos, value); found {
				rows = append(rows, id)
			}
			continue
		}
		var hits []int
		if idx != nil {
			if f, ok := key.(float64); ok {
				key = int64(f)
			}
			var err error
			hits, err = table.LookupSecondaryIndexPoint(idx, []any{key})
			if err != nil {
				return nil, false, err
			}
		} else {
			if hash == nil {
				hash = getConstraintIndex(table, pos)
			}
			hits = lookupConstraintIndexRowsInto(hash, key, scratch[:0])
		}
		if len(hits) > maxRows-len(rows) {
			return nil, false, nil
		}
		rows = append(rows, hits...)
	}
	slices.Sort(rows)
	return slices.Compact(rows), true, nil
}

// collectIndexChoices accepts only literal equality leaves. It never evaluates
// expressions or subqueries while planning, and bound literals are inspected
// afresh on each execution rather than retained as cached candidate IDs.
func collectIndexChoices(expr Expr, out *[]*Binary) bool {
	if len(*out) >= maxIndexChoices {
		return false
	}
	switch ex := expr.(type) {
	case *Binary:
		if ex.Op == "OR" {
			return collectIndexChoices(ex.Left, out) && collectIndexChoices(ex.Right, out)
		}
		if ex.Op != "=" {
			return false
		}
		_, leftRef := ex.Left.(*VarRef)
		_, rightLit := ex.Right.(*Literal)
		_, rightRef := ex.Right.(*VarRef)
		_, leftLit := ex.Left.(*Literal)
		if (!leftRef || !rightLit) && (!rightRef || !leftLit) {
			return false
		}
		*out = append(*out, ex)
		return true
	case *InExpr:
		if ex.Negate || ex.Subquery || len(ex.Values) > maxIndexChoices-len(*out) {
			return false
		}
		if _, ok := ex.Expr.(*VarRef); !ok {
			return false
		}
		for _, value := range ex.Values {
			if _, ok := value.(*Literal); !ok {
				return false
			}
		}
		choices := make([]Binary, len(ex.Values))
		for i, value := range ex.Values {
			choices[i] = Binary{Op: "=", Left: ex.Expr, Right: value}
			*out = append(*out, &choices[i])
		}
		return true
	default:
		return false
	}
}
