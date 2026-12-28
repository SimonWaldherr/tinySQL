package engine

import (
	"bytes"
	"errors"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ErrBatchUnsupported requests ordinary per-statement execution. It can only
// be returned before the first row is published.
var ErrBatchUnsupported = errors.New("batch requires individual inserts")

type insertBatch struct {
	count  int
	width  int
	argsAt func(int) []any
}

// NewBatchInsert is for a single VALUES tuple of positional parameters in
// binding order. The driver checks that shape before borrowing the input.
func NewBatchInsert(table string, cols []string, count, width int, argsAt func(int) []any) *Insert {
	return &Insert{Table: table, Cols: cols, batch: &insertBatch{count, width, argsAt}}
}

// Consult the live schema under the statement's content lock. Only group
// inserts for which no row can independently fail or run user code.
func (b *insertBatch) stage(plan *dmlPlan, cols []string) [][]any {
	t := planTable(plan)
	if t == nil || plan.hasTriggers() || len(t.Cols) != b.width || len(t.Indexes) != 0 ||
		len(t.CheckConstraints) != 0 || (len(cols) != 0 && len(cols) != b.width) {
		return nil
	}
	for i, col := range t.Cols {
		if col.Constraint != storage.NoConstraint || col.AutoIncrement || col.StrictJSON {
			return nil
		}
		if len(cols) != 0 {
			if pos, err := t.ColIndex(cols[i]); err != nil || pos != i {
				return nil
			}
		}
	}
	arena := dmlRowArena{rowsPerBlock: min(b.count, 64)}
	rows := make([][]any, b.count)
	for i := range rows {
		args := b.argsAt(i)
		if len(args) != b.width {
			return nil
		}
		row := arena.row(b.width)
		for j, value := range args {
			col := &t.Cols[j]
			switch v := value.(type) {
			case int64:
				if int64(int(v)) != v {
					return nil
				}
				value = int(v)
			case []byte:
				if !isNativeBlobColumn(*col) || v == nil {
					return nil
				}
				// The caller can reuse its binary buffer as soon as the call returns.
				row[j] = bytes.Clone(v)
				continue
			}
			if !storedScalarLiteral(col, value) {
				return nil
			}
			row[j] = value
		}
		rows[i] = row
	}
	return rows
}
