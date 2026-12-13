package engine

import (
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Bind only projections that cannot fail or observe other writes. Expressions
// and unresolved names must still be evaluated after the statement completes.
type returningColumn struct {
	key   string
	index int
}

func bindReturningColumns(t *storage.Table, items []SelectItem) []returningColumn {
	if len(items) == 0 {
		return nil
	}
	bindings := t.ColumnBindings()
	fields := make([]returningColumn, 0, len(items))
	for i, item := range items {
		if item.Star {
			for j, col := range t.Cols {
				fields = append(fields, returningColumn{strings.ToLower(col.Name), j})
			}
			continue
		}
		ref, ok := item.Expr.(*VarRef)
		if !ok {
			return nil
		}
		index, ok := bindings[strings.ToLower(ref.Name)]
		if !ok {
			return nil
		}
		fields = append(fields, returningColumn{strings.ToLower(projName(item, i)), index})
	}
	return fields
}

func projectReturningColumns(fields []returningColumn, raw []any) Row {
	out := make(Row, len(fields))
	for _, field := range fields {
		out[field.key] = raw[field.index]
	}
	return out
}
