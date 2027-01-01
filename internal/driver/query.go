// Queries: turning a statement into driver.Rows.
package driver

import (
	"context"
	"database/sql/driver"
	"reflect"
	"sync"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

func (c *conn) querySQL(ctx context.Context, sqlStr string) (driver.Rows, error) {
	if looksLikeTransactionControl(sqlStr) {
		if _, handled, err := c.execTransactionControl(ctx, sqlStr); handled {
			if err != nil {
				return nil, err
			}
			return emptyRows{}, nil
		}
	}
	// Queries return a driver.Rows. Some write statements are row-producing
	// too (DML ... RETURNING), so keep their normal writer/persistence path
	// while forwarding the engine's ResultSet instead of discarding it.
	st, err := parseSQLCachedContext(ctx, sqlStr)
	if err != nil {
		return nil, err
	}

	if statementReturnsRows(st) {
		if isWriteStatement(st) {
			rs, err := c.executeWriteStatement(ctx, st)
			if err != nil {
				return nil, err
			}
			return newResultRows(rs), nil
		}
		return c.queryStatement(ctx, st)
	}

	// For statements with no result rows, execute via the pre-parsed statement
	// (no re-parse) and return an empty set to satisfy driver.Rows.
	if _, err = c.execStatement(ctx, st); err != nil {
		return nil, err
	}
	return emptyRows{}, nil
}

// statementReturnsRows identifies the database/sql Query shapes for which
// engine.Execute produces result rows. PRAGMA is intentionally included for
// read pragmas such as table_info; CALL lets database/sql clients consume a
// procedure's ResultSet through Query/QueryRow.
func statementReturnsRows(st engine.Statement) bool {
	switch s := st.(type) {
	case *engine.Select, *engine.Explain, *engine.Pragma, *engine.CallProcedure:
		return true
	case *engine.Insert:
		return len(s.Returning) > 0
	case *engine.Update:
		return len(s.Returning) > 0
	case *engine.Delete:
		return len(s.Returning) > 0
	default:
		return false
	}
}

// queryStatement executes an already parsed read-shaped statement. It is
// deliberately shared by normal and prepared queries so locking, snapshots,
// and database/sql row ownership remain identical.
func (c *conn) queryStatement(ctx context.Context, st engine.Statement) (driver.Rows, error) {
	return c.queryStatementWithExecution(ctx, st, nil)
}

// queryStatementWithExecution executes a read-shaped statement. Directly
// streamable scans transfer the reader reservation and borrowed execution to
// the stream completion path. Materialized queries release both synchronously.
//
// For prepared statements, exec owns the bound AST. Keeping exec until the
// producer stops prevents another query from overwriting its literal slots.
// Passing the execution directly lets short and materialized queries return
// it to the pool without allocating a cleanup closure.
func (c *conn) queryStatementWithExecution(ctx context.Context, st engine.Statement, exec *preparedExecution) (driver.Rows, error) {
	c.freezeSavepoints()
	if err := c.srv.acquireReader(ctx); err != nil {
		exec.release()
		return nil, err
	}
	var streamSelect engine.StreamableSelect
	if exec != nil {
		streamSelect = exec.streamSelect
	} else {
		streamSelect = engine.SelectForStreaming(st)
	}
	if !streamSelect.Valid() {
		var rs *engine.ResultSet
		var columns *engine.ColumnarResultSet
		var cursor *engine.SequenceCursor
		var err error
		if sel, ok := st.(*engine.Select); ok && prefersColumnarResult(sel) {
			if exec != nil && sel.Limit != nil && engine.SelectForOrderedColumns(sel) {
				result, err := c.queryPage(ctx, sel)
				c.srv.releaseReader()
				exec.release()
				return result, err
			}
			rs, columns, err = engine.QueryColumnarWithReadGuard(ctx, c.currentDB(), c.tenant, sel, &c.srv.mu, &cursor)
		} else {
			rs, err = engine.ExecuteWithReadGuard(ctx, c.currentDB(), c.tenant, st, &c.srv.mu)
		}
		c.srv.releaseReader()
		exec.release()
		if err != nil {
			return nil, err
		}
		if cursor != nil {
			return newSequenceRows(ctx, c.srv, cursor, columns), nil
		}
		if columns != nil {
			return newColumnarRows(columns), nil
		}
		return newResultRows(rs), nil
	}
	c.srv.mu.RLock()
	stream, result, err := streamSelect.ExecuteOrRow(ctx, c.currentDB(), c.tenant)
	// ExecuteStream does not return until its producer has either pinned an
	// immutable table snapshot, opened a read-only paged cursor, retained the
	// storage content read lock, or finished materializing. The server lock is
	// therefore no longer needed after the header arrives. Releasing it here
	// lets a writer proceed concurrently with a slow client; storage's table
	// copy-on-write keeps the stream's result snapshot stable.
	c.srv.mu.RUnlock()
	if err != nil || stream == nil {
		c.srv.releaseReader()
		exec.release()
		if err != nil {
			return nil, err
		}
		return newCompletedRows(result), nil
	}
	// Small scans can finish inside ExecuteStream. Their buffered rows no
	// longer need the reader reservation or the borrowed prepared AST, so
	// release both here without allocating a completion watcher goroutine.
	select {
	case <-stream.Done():
		c.srv.releaseReader()
		exec.release()
		return newStreamRows(stream, nil), nil
	default:
	}
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			c.srv.releaseReader()
			exec.release()
		})
	}
	// Buffered rows no longer refer to the database or the prepared statement.
	// Release their ownership as soon as production completes; Close retains
	// the same release path for a producer blocked by backpressure.
	go func() {
		<-stream.Done()
		release()
	}()
	return newStreamRows(stream, release), nil
}

func prefersColumnarResult(s *engine.Select) bool {
	if len(s.CTEs) != 0 {
		return false
	}
	if len(s.Joins) == 0 {
		return len(s.GroupBy) != 0 || engine.SelectForOrderedColumns(s) || engine.SelectForWindowColumns(s) || engine.SelectForRankedSearchColumns(s)
	}
	if len(s.Joins) != 1 {
		return false
	}
	if len(s.OrderBy) != 0 && s.Limit != nil {
		return *s.Limit > 0 && s.Where == nil
	}
	if len(s.OrderBy) != 0 && (len(s.OrderBy) != 1 || s.OrderBy[0].Desc || s.Where == nil) {
		return false
	}
	if s.Joins[0].Type != engine.JoinInner || s.Distinct || len(s.DistinctOn) != 0 ||
		len(s.GroupBy) != 0 || s.Having != nil || s.Union != nil || s.Limit != nil || s.Offset != nil {
		return false
	}
	for _, projection := range s.Projs {
		if _, ok := projection.Expr.(*engine.VarRef); !ok || projection.Star {
			return false
		}
	}
	return true
}

// CheckNamedValue preserves tinySQL's vector/JSON extensions while honoring
// database/sql's Valuer, pointer and scalar-alias conversion contracts.
func (c *conn) CheckNamedValue(nv *driver.NamedValue) error {
	value, err := normalizeDriverArgument(nv.Value)
	if err != nil {
		return err
	}
	nv.Value = value
	return nil
}

func normalizeDriverArgument(value any) (any, error) {
	switch v := value.(type) {
	case nil, int64, float64, bool, string:
		return v, nil
	case int:
		return int64(v), nil
	case time.Time:
		return v.UTC().Format(time.RFC3339Nano), nil
	case []byte:
		return append([]byte(nil), v...), nil
	}
	// Use the standard converter for Valuer, including its nil-pointer
	// handling and validation of the returned driver.Value. Never swallow
	// these errors in the native JSON/vector extension fallback below.
	if _, ok := value.(driver.Valuer); ok {
		converted, err := driver.DefaultParameterConverter.ConvertValue(value)
		if err != nil {
			return nil, err
		}
		return normalizeDriverArgument(converted)
	}
	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return nil, nil
		}
		return normalizeDriverArgument(rv.Elem().Interface())
	case reflect.Map, reflect.Array, reflect.Struct:
		return value, nil
	case reflect.Slice:
		if rv.Type().Elem().Kind() != reflect.Uint8 {
			return value, nil
		}
	}
	converted, err := driver.DefaultParameterConverter.ConvertValue(value)
	if err != nil {
		return nil, err
	}
	return normalizeDriverArgument(converted)
}
