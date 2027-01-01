package engine

import (
	"context"
	"slices"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// DriverPage is exclusive to one open driver.Rows. Only the top-level
// ordered projection may use this storage. ExecuteColumnar results always
// own their slices, and a nested SELECT must never overwrite its parent.
type DriverPage struct {
	Columns ColumnarResultSet
	Cursor  *SequenceCursor
	plan    simpleSelectPlan
	ids     [64]int
	prefix  [4]any
	vectors [4][]any
	cells   [128]any
}

// Query runs with the same statement guards as QueryColumnarWithReadGuard.
// Drop table and parameter references before the driver releases the AST.
func (p *DriverPage) Query(ctx context.Context, db *storage.DB, tenant string, stmt *Select, guard *sync.RWMutex) (*ResultSet, error) {
	guard.RLock()
	defer guard.RUnlock()
	rs, err := executeStatementGuarded(ctx, db, tenant, stmt, &p.Columns, nil, guard, false, driverOutput{cursor: &p.Cursor, page: p})
	p.plan = simpleSelectPlan{}
	clear(p.prefix[:])
	return rs, err
}

// Column names may outlive Rows.Close. Only the value slices are borrowed.
func (p *DriverPage) project(cols []string, n int) ColumnarResultSet {
	if len(cols) > len(p.vectors) || n > len(p.cells)/max(1, len(cols)) {
		return newColumnarResult(cols, n)
	}
	for i := range cols {
		p.vectors[i] = p.cells[i*n : i*n : (i+1)*n]
	}
	return ColumnarResultSet{Cols: slices.Clone(cols), Values: p.vectors[:len(cols)]}
}

type driverOutput struct {
	cursor **SequenceCursor
	page   *DriverPage
}
