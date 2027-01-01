package driver

import (
	"context"
	"database/sql/driver"
	"io"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

var driverPages = sync.Pool{New: func() any { return new(engine.DriverPage) }}

func releaseDriverPage(p *engine.DriverPage) {
	*p = engine.DriverPage{}
	driverPages.Put(p)
}

func (c *conn) queryPage(ctx context.Context, sel *engine.Select) (driver.Rows, error) {
	p := driverPages.Get().(*engine.DriverPage)
	rs, err := p.Query(ctx, c.currentDB(), c.tenant, sel, &c.srv.mu)
	if err != nil {
		releaseDriverPage(p)
		return nil, err
	}
	if rs != nil {
		releaseDriverPage(p)
		return newResultRows(rs), nil
	}
	if p.Cursor != nil {
		// The pager owns its batch slices and can refill them after Query.
		batch, cursor := p.Columns, p.Cursor
		releaseDriverPage(p)
		return newSequenceRows(ctx, c.srv, cursor, &batch), nil
	}
	return &pageRows{page: p, cols: p.Columns.Cols}, nil
}

// The handle and column metadata can outlive Close. Only the private
// execution buffers return to the pool. Copy each cell under the lock,
// then release it before calling a user-defined Scanner or JSON marshaler.
type pageRows struct {
	emptyRows
	mu   sync.Mutex
	page *engine.DriverPage
	cols []string
	next int
}

var _ driver.RowsColumnScanner = (*pageRows)(nil)

func (r *pageRows) Columns() []string { return r.cols }

func (r *pageRows) Close() error {
	r.mu.Lock()
	p := r.page
	r.page = nil
	r.mu.Unlock()
	if p != nil {
		releaseDriverPage(p)
	}
	return nil
}

func (r *pageRows) NextRow() error {
	r.mu.Lock()
	if r.page == nil || r.next >= r.page.Columns.RowCount {
		r.mu.Unlock()
		if err := r.Close(); err != nil {
			return err
		}
		return io.EOF
	}
	r.next++
	r.mu.Unlock()
	return nil
}

func (r *pageRows) cell(i int) (any, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.page == nil || r.next == 0 {
		return nil, io.EOF
	}
	return r.page.Columns.Values[i][r.next-1], nil
}

func (r *pageRows) Next(dest []driver.Value) error {
	if err := r.NextRow(); err != nil {
		return err
	}
	for i, name := range r.cols {
		v, err := r.cell(i)
		if err != nil {
			return err
		}
		dest[i], err = driverResultValue(v, name)
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *pageRows) ScanColumn(ctx driver.ScanContext, i int, dest any) error {
	v, err := r.cell(i)
	if err != nil {
		return err
	}
	return scanResultValue(ctx, dest, v, r.cols[i])
}
