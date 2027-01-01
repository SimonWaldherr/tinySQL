// Result rows handed back to database/sql, and the column metadata it can ask
// for.
package driver

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type rows struct {
	// Close detaches the row storage even when the caller retains this handle.
	// Next takes its own reference so Close can stop a producer while Next waits.
	rs        atomic.Pointer[engine.ResultSet]
	stream    atomic.Pointer[engine.ResultStream]
	columnar  atomic.Pointer[engine.ColumnarResultSet]
	cols      []string
	lowerCols []string
	i         int

	// onClose owns resources that must outlive a streamed result: the server's
	// reader slot and, for a prepared SELECT, its borrowed AST. The server
	// RLock is released once ExecuteStream establishes its storage snapshot.
	// It is intentionally run only after ResultStream.Close has waited for its
	// producer, so neither the database nor a pooled prepared execution can be
	// reused while the producer still references it.
	onClose   func()
	closeOnce sync.Once
	closeErr  error
}

func newResultRows(rs *engine.ResultSet) *rows {
	r := &rows{}
	if rs != nil {
		r.cols = rs.Cols
		r.rs.Store(rs)
	}
	return r
}

func newStreamRows(stream *engine.ResultStream, onClose func()) *rows {
	r := &rows{cols: stream.Columns(), onClose: onClose}
	r.stream.Store(stream)
	return r
}

func newColumnarRows(result *engine.ColumnarResultSet) *rows {
	r := &rows{cols: result.Cols}
	r.columnar.Store(result)
	return r
}

func (r *rows) Columns() []string { return r.cols }

func (r *rows) Close() error {
	r.closeOnce.Do(func() {
		r.rs.Store(nil)
		r.columnar.Store(nil)
		if stream := r.stream.Swap(nil); stream != nil {
			r.closeErr = stream.Close()
		}
		onClose := r.onClose
		r.onClose = nil
		if onClose != nil {
			onClose()
		}
	})
	return r.closeErr
}

func (r *rows) Next(dest []driver.Value) error {
	if stream := r.stream.Load(); stream != nil {
		if !stream.Next() {
			err := stream.Err()
			if closeErr := r.Close(); err == nil {
				err = closeErr
			}
			if err != nil {
				return err
			}
			return io.EOF
		}
		row := stream.Row()
		if r.stream.Load() == nil {
			// Close detached the source while Next was waiting for a row.
			stream.ReleaseRow(row)
			if err := r.Close(); err != nil {
				return err
			}
			return io.EOF
		}
		err := r.copyRow(row, r.cols, dest)
		// copyRow has already read every value it needs out of row into dest;
		// nothing else can still reference this specific map (see
		// ResultStream.ReleaseRow's doc comment), so hand it back for reuse.
		stream.ReleaseRow(row)
		return err
	}

	if result := r.columnar.Load(); result != nil {
		if r.i >= result.RowCount {
			if err := r.Close(); err != nil {
				return err
			}
			return io.EOF
		}
		for i, values := range result.Values {
			var err error
			dest[i], err = driverResultValue(values[r.i], r.cols[i])
			if err != nil {
				return err
			}
		}
		r.i++
		return nil
	}

	rs := r.rs.Load()
	if rs == nil || r.i >= len(rs.Rows) {
		if err := r.Close(); err != nil {
			return err
		}
		return io.EOF
	}
	if err := r.copyRow(rs.Rows[r.i], r.cols, dest); err != nil {
		return err
	}
	r.i++
	return nil
}

func (r *rows) copyRow(row engine.Row, cols []string, dest []driver.Value) error {
	if len(r.lowerCols) != len(cols) {
		// Parser-produced output names are overwhelmingly already lowercase.
		// Reuse Cols itself in that common case and allocate a separate key slice
		// only after encountering a name that actually needs case folding.
		r.lowerCols = cols
		copied := false
		for i, c := range cols {
			lower := strings.ToLower(c)
			if lower == c {
				continue
			}
			if !copied {
				r.lowerCols = append([]string(nil), cols...)
				copied = true
			}
			r.lowerCols[i] = lower
		}
	}
	for i := range cols {
		var err error
		dest[i], err = driverResultValue(row[r.lowerCols[i]], cols[i])
		if err != nil {
			return err
		}
	}
	return nil
}

func scanResultValue(ctx driver.ScanContext, dest, v any, column string) error {
	switch n := v.(type) {
	case []byte:
		// Copy once into the caller's slice. An empty BLOB stays distinct
		// from a SQL NULL. Scanner and RawBytes still get detached storage.
		if d, ok := dest.(*[]byte); ok && d != nil {
			*d = append([]byte{}, n...)
			return nil
		}
	case int:
		// Avoid boxing as int64 and converting back through decimal
		// text when the destination already has the right type.
		switch d := dest.(type) {
		case *int:
			if d != nil {
				*d = n
				return nil
			}
		case *int64:
			if d != nil {
				*d = int64(n)
				return nil
			}
		}
	case int64:
		if d, ok := dest.(*int); ok && d != nil && int64(int(n)) == n {
			*d = int(n)
			return nil
		}
	}
	value, err := driverResultValue(v, column)
	if err != nil {
		return err
	}
	return sql.ConvertAssign(ctx, dest, value)
}

func driverResultValue(v any, column string) (driver.Value, error) {
	switch vv := v.(type) {
	case nil, int64, float64, bool, string, time.Time:
		// Preserve the existing database/sql-supported interface box.
		return v, nil
	case int:
		return int64(vv), nil
	case []byte:
		// Return an owned BLOB, preserving the distinction between an
		// empty or typed nil []byte and a SQL NULL.
		return append([]byte{}, vv...), nil
	default:
		return encodeDriverResultValue(vv, column)
	}
}

func encodeDriverResultValue(v any, column string) (driver.Value, error) {
	b, err := storage.JSONMarshal(v)
	if err != nil {
		return nil, fmt.Errorf("tinysql: encode column %q: %w", column, err)
	}
	return string(b), nil
}

// Optional ColumnType* (informativ)
func (r *rows) ColumnTypeDatabaseTypeName(i int) string { return "TEXT" }

func (r *rows) ColumnTypeNullable(i int) (bool, bool) { return true, true }

func (r *rows) ColumnTypeScanType(i int) reflect.Type { return reflect.TypeFor[any]() }

var (
	_ driver.RowsColumnTypeScanType = (*rows)(nil)
	_ driver.RowsColumnTypeScanType = emptyRows{}
)

type emptyRows struct{}

func (emptyRows) Columns() []string { return []string{} }

func (emptyRows) Close() error { return nil }

func (emptyRows) Next([]driver.Value) error { return io.EOF }

func (emptyRows) ColumnTypeDatabaseTypeName(int) string { return "TEXT" }

func (emptyRows) ColumnTypeNullable(int) (bool, bool) { return true, true }

func (emptyRows) ColumnTypeScanType(int) reflect.Type { return reflect.TypeFor[any]() }
