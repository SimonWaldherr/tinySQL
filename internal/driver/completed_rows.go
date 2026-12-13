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
	mu   sync.Mutex
	cols []string
	row  engine.Row
	err  error
	col  [1]string
}

func newCompletedRows(result engine.CompletedSelectRow) driver.Rows {
	if value, present, inline := result.ScalarValue(); inline {
		return &completedScalarRows{
			col: [1]string{result.Cols[0]}, value: value, present: present,
			err: result.Err, owned: result.OwnsScalar,
		}
	}
	r := &completedRows{row: result.Row, err: result.Err}
	if len(result.Cols) == 1 {
		r.col[0] = result.Cols[0]
		r.cols = r.col[:]
	} else {
		r.cols = append([]string(nil), result.Cols...)
	}
	return r
}

func (r *completedRows) Columns() []string { return r.cols }

func (*completedRows) ColumnTypeDatabaseTypeName(int) string { return "TEXT" }

func (*completedRows) ColumnTypeNullable(int) (bool, bool) { return true, true }

func (*completedRows) ColumnTypeScanType(int) reflect.Type { return reflect.TypeFor[any]() }

// take moves the row to either Next or Close, whoever reaches it first.
// Neither conversion nor returning the row to the engine needs the mutex.
func (r *completedRows) take() engine.CompletedSelectRow {
	r.mu.Lock()
	result := engine.CompletedSelectRow{Cols: r.cols, Row: r.row, Err: r.err}
	r.row = nil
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

type completedScalarRows struct {
	mu      sync.Mutex
	col     [1]string
	value   any
	err     error
	present bool
	owned   bool
}

func (r *completedScalarRows) Columns() []string { return r.col[:] }

func (*completedScalarRows) ColumnTypeDatabaseTypeName(int) string { return "TEXT" }

func (*completedScalarRows) ColumnTypeNullable(int) (bool, bool) { return true, true }

func (*completedScalarRows) ColumnTypeScanType(int) reflect.Type { return reflect.TypeFor[any]() }

func (r *completedScalarRows) take() (any, bool) {
	r.mu.Lock()
	value, present := r.value, r.present
	r.value, r.present = nil, false
	r.mu.Unlock()
	return value, present
}

func (r *completedScalarRows) Close() error {
	r.take()
	return r.err
}

func (r *completedScalarRows) Next(dest []driver.Value) error {
	value, present := r.take()
	if !present {
		if r.err != nil {
			return r.err
		}
		return io.EOF
	}
	// An overflow BLOB can be a subslice of an encoded row. Don't expose
	// following columns through its capacity. Keep the usual empty/NULL rules.
	if blob, ok := value.([]byte); ok && r.owned && len(blob) > 0 {
		dest[0] = blob[:len(blob):len(blob)]
		return nil
	}
	var err error
	dest[0], err = driverResultValue(value, r.col[0])
	return err
}
