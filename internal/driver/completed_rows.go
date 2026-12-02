package driver

import (
	"database/sql/driver"
	"io"
	"reflect"
	"strings"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

// completedRows holds a synchronous zero- or one-row result. The driver has
// already released the connection's reader reservation and prepared AST.
type completedRows struct {
	mu     sync.Mutex
	result engine.CompletedSelectRow
	col    [1]string
}

func newCompletedRows(result engine.CompletedSelectRow) *completedRows {
	r := &completedRows{result: result}
	if len(result.Cols) == 1 {
		r.col[0] = result.Cols[0]
		r.result.Cols = r.col[:]
	} else {
		r.result.Cols = append([]string(nil), result.Cols...)
	}
	return r
}

func (r *completedRows) Columns() []string { return r.result.Cols }

func (*completedRows) ColumnTypeDatabaseTypeName(int) string { return "TEXT" }

func (*completedRows) ColumnTypeNullable(int) (bool, bool) { return true, true }

func (*completedRows) ColumnTypeScanType(int) reflect.Type { return reflect.TypeFor[any]() }

// take moves the row to either Next or Close, whoever reaches it first.
// Neither conversion nor returning the row to the engine needs the mutex.
func (r *completedRows) take() engine.CompletedSelectRow {
	r.mu.Lock()
	result := r.result
	r.result.Row = nil
	r.mu.Unlock()
	return result
}

func (r *completedRows) Close() error {
	result := r.take()
	result.ReleaseRow()
	return result.Err
}

func (r *completedRows) Next(dest []driver.Value) error {
	result := r.take()
	if result.Row == nil {
		if result.Err != nil {
			return result.Err
		}
		return io.EOF
	}
	defer result.ReleaseRow()
	for i, col := range result.Cols {
		var err error
		dest[i], err = driverResultValue(result.Row[strings.ToLower(col)], col)
		if err != nil {
			return err
		}
	}
	return nil
}
