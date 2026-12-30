package driver

import (
	"context"
	"database/sql/driver"
	"io"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

// sequenceRows holds a single batch from a read-only pager. Reserve a
// reader only during a refill, so a paused client cannot exhaust the pool.
type sequenceRows struct {
	emptyRows
	mu     sync.Mutex
	stop   func()
	ctx    context.Context
	server *server
	cursor *engine.SequenceCursor
	batch  *engine.ColumnarResultSet
	cols   []string
	i      int
}

func newSequenceRows(ctx context.Context, srv *server, cursor *engine.SequenceCursor, batch *engine.ColumnarResultSet) *sequenceRows {
	ctx, cancel := context.WithCancel(ctx)
	return &sequenceRows{ctx: ctx, stop: sync.OnceFunc(cancel), server: srv, cursor: cursor, batch: batch, cols: batch.Cols}
}

func (r *sequenceRows) Columns() []string { return r.cols }

func (r *sequenceRows) Close() error {
	// A concurrent Next may be waiting for a reader slot.
	r.stop()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ctx, r.server, r.cursor, r.batch = nil, nil, nil, nil
	return nil
}

func (r *sequenceRows) Next(dest []driver.Value) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.batch == nil {
		return io.EOF
	}
	if err := r.ctx.Err(); err != nil {
		return context.Cause(r.ctx)
	}
	if r.i >= r.batch.RowCount {
		if r.cursor.Done() {
			return io.EOF
		}
		if err := r.server.acquireReader(r.ctx); err != nil {
			return err
		}
		err := r.cursor.Read(r.ctx, r.batch)
		r.server.releaseReader()
		if err != nil {
			return err
		}
		if r.batch.RowCount == 0 {
			return io.EOF
		}
		r.i = 0
	}
	for i, values := range r.batch.Values {
		value := values[r.i]
		values[r.i] = nil
		// Each projected BLOB was detached from the pager exactly once.
		// Transfer ownership without copying it a second time.
		if b, ok := value.([]byte); ok {
			if b == nil {
				value = []byte{}
			}
			dest[i] = value
		} else {
			var err error
			dest[i], err = driverResultValue(value, r.cols[i])
			if err != nil {
				return err
			}
		}
	}
	r.i++
	return nil
}
