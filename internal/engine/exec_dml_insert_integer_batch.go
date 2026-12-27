package engine

import (
	"fmt"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// For scalar batches into an empty table, build rows and the integer primary
// key map together. Nothing is published until the whole batch has passed.
func insertEmptyKeyedBatch(env ExecEnv, table *storage.Table, values [][]Expr) (bool, error) {
	if len(values) < 16 || len(table.Rows) != 0 || len(table.Indexes) != 0 || len(table.CheckConstraints) != 0 {
		return false, nil
	}
	primary := -1
	for i, col := range table.Cols {
		switch col.Constraint {
		case storage.NoConstraint:
		case storage.PrimaryKey:
			if primary >= 0 || col.Type != storage.IntType {
				return false, nil
			}
			primary = i
		default:
			return false, nil
		}
	}
	if primary < 0 {
		return false, nil
	}

	var rows [][]any
	var index *constraintIndexEntry
	arena := dmlRowArena{rowsPerBlock: min(len(values), 64)}
	for i, expressions := range values {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return true, err
			}
		}
		if len(expressions) != len(table.Cols) {
			return true, fmt.Errorf("INSERT expects %d values", len(table.Cols))
		}
		row := arena.row(len(table.Cols))
		for j, expr := range expressions {
			lit, ok := expr.(*Literal)
			if !ok {
				return false, nil
			}
			col := &table.Cols[j]
			if lit.Val == nil && j != primary && !col.NotNull {
				continue
			}
			if !storedScalarLiteral(col, lit.Val) {
				return false, nil
			}
			row[j] = lit.Val
		}
		// Defer batch-sized allocations until the first row is eligible.
		if i == 0 {
			rows = make([][]any, 0, len(values))
			index = newConstraintIndexEntry(min(len(values), 4096))
		}
		key := row[primary]
		if _, exists := index.rows[key]; exists {
			return true, fmt.Errorf("duplicate PRIMARY KEY value for column %q", table.Cols[primary].Name)
		}
		index.rows[key] = i
		index.observeMaximum(key, i)
		rows = append(rows, row)
	}
	if err := checkCtx(env.ctx); err != nil {
		return true, err
	}
	index.rowCount = len(rows)
	table.DerivedLock()
	constraintIndexSetOf(table, true).cols[primary] = index
	table.Rows = rows
	table.DerivedUnlock()
	return true, nil
}
