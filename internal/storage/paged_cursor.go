package storage

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/SimonWaldherr/tinySQL/internal/storage/pager"
)

// PagedRowCursor advances through one immutable PagedIndex table or index
// interval in bounded decoded batches. It is intentionally single-consumer:
// ResultStream owns one producer goroutine, and retaining a mutex here would
// put it on the per-batch hot path for no useful concurrency.
//
// Each NextBatch call holds the pager read lock only while it decodes that
// batch. Callers must process/send the returned rows after NextBatch returns,
// so slow downstream consumers cannot retain a pager lock.
type PagedRowCursor struct {
	backend *PagedIndexBackend
	tenant  string
	table   string

	interval pager.IndexRange

	locator    *PagedIndexLocator
	rowIDs     []int64
	decodeJSON func(string) (any, bool)

	firstID    int // next physical row for projected table batches
	window     *pager.RowScanWindow
	resumeKey  []byte
	resumeSkip int
	done       bool
}

// OpenPagedTableCursor starts an ordered table-row cursor. ok is false for a
// database without the ModePagedIndex backend.
func (db *DB) OpenPagedTableCursor(tenant, table string) (cursor *PagedRowCursor, ok bool, err error) {
	if db == nil {
		return nil, false, nil
	}
	backend, ok := db.backend.(*PagedIndexBackend)
	if !ok {
		return nil, false, nil
	}
	return &PagedRowCursor{backend: backend, tenant: tenant, table: table}, true, nil
}

// OpenPagedIndexRangeCursor starts an ordered index cursor over inclusive raw
// index-key bounds. The keys are copied because planner scratch buffers must
// not outlive plan construction. ok is false for non-paged storage.
func (db *DB) OpenPagedIndexRangeCursor(tenant, table, indexName string, startKey, endKey []byte) (cursor *PagedRowCursor, ok bool, err error) {
	if db == nil {
		return nil, false, nil
	}
	backend, ok := db.backend.(*PagedIndexBackend)
	if !ok {
		return nil, false, nil
	}
	r := pager.IndexRange{
		Tenant: tenant, Table: table, IndexName: indexName,
		StartKey: append([]byte(nil), startKey...),
		EndKey:   append([]byte(nil), endKey...),
	}
	if backend.IsReadOnly() {
		locator, found, err := backend.LocateIndex(tenant, table, indexName)
		if err != nil {
			return nil, false, err
		}
		if found {
			r.TableRoot, r.IndexRoot = locator.tableRoot, locator.indexRoot
		}
	}
	return &PagedRowCursor{backend: backend, interval: r}, true, nil
}

// TextKeyScan selects a window of the matching rows. Keys is scratch
// space owned by the query. Start and End count matches, including the
// skipped prefix, so missing keys never truncate a page.
type TextKeyScan struct {
	Keys           []string
	KeyOrder, Desc bool
	Start, End     int
	DecodeJSON     func(string) (any, bool)
}

// OpenTextKeyCursor resolves a list of complete keys for a unique text
// index. A writable database must keep its content read lock for the entire
// cursor lifetime. A read-only stream can release it between batches.
func (locator *PagedIndexLocator) OpenTextKeyCursor(ctx context.Context, scan TextKeyScan) (*PagedRowCursor, error) {
	if scan.Start < 0 || scan.End < scan.Start {
		return nil, fmt.Errorf("invalid text key scan bounds")
	}
	keys := scan.Keys
	maxHits := len(keys)
	if scan.KeyOrder {
		// Sort the original strings. The encoded keys include length prefixes.
		slices.Sort(keys)
		keys = slices.Compact(keys)
		if scan.Desc {
			slices.Reverse(keys)
		}
		maxHits = scan.End
	}
	ids, err := locator.page.ResolveUniqueKeys(ctx, locator.indexRoot, locator.indexName, len(keys), maxHits, func(dst []byte, i int) []byte {
		return AppendCanonicalIndexText(dst, []byte(keys[i]))
	})
	if err != nil {
		return nil, err
	}
	if !scan.KeyOrder {
		// Preserve table order and emit repeated matches only once.
		slices.Sort(ids)
		ids = slices.Compact(ids)
	}
	ids = ids[min(scan.Start, len(ids)):min(scan.End, len(ids))]
	return &PagedRowCursor{locator: locator, rowIDs: ids, decodeJSON: scan.DecodeJSON, done: len(ids) == 0}, nil
}

// FilterNextComponent checks the numeric component after the range column
// before fetching table rows. prefixBytes is the encoded equality prefix.
// Leave ambiguous keys to the query's residual predicate.
func (c *PagedRowCursor) FilterNextComponent(prefixBytes int, bounds IndexNextBounds) {
	filter := newNextComponentFilter(bounds)
	if filter == nil || prefixBytes < 0 {
		return
	}
	var scratch []byte
	c.interval.Seek = func(key []byte) []byte {
		if len(key) < prefixBytes || !validNumericKey(key[prefixBytes:]) {
			return nil
		}
		off := prefixBytes + numericComponentLen
		y := key[off:]
		if !filter.excludes(y) {
			return nil
		}
		// Within one X, only skip Y components of the same numeric type.
		// Leave different tags and missing components for SQL to recheck.
		scratch = append(scratch[:0], key[:off]...)
		if numericKeyPayload(y) < filter.lo {
			scratch = appendIndexNumber(scratch, filter.tag, filter.lo)
		} else {
			// The following type tag sorts after even the largest value
			// of this type and all suffixes attached to that value.
			scratch = append(scratch, filter.tag+1)
		}
		return scratch
	}
}

// NextRowIDs advances an index range into caller-owned scratch space.
// As with NextBatch, filtered ranges can return no IDs before EOF.
func (c *PagedRowCursor) NextRowIDs(dst []int64) ([]int64, error) {
	if c == nil || c.done {
		return nil, nil
	}
	if c.interval.IndexName == "" {
		return nil, fmt.Errorf("row IDs require an index range cursor")
	}
	ids, nextKey, nextSkip, done, err := c.backend.page.ScanRangeIDsBatch(c.interval, c.resumeKey, c.resumeSkip, dst)
	if err != nil {
		return nil, err
	}
	c.resumeKey, c.resumeSkip, c.done = nextKey, nextSkip, done
	return ids, nil
}

// FinishIntegerGroup keeps all remaining postings tied on the current range
// component, including any suffix keys. A filtered batch may resume on the
// next unvisited key, in which case this conservatively keeps that group too.
func (c *PagedRowCursor) FinishIntegerGroup(prefixBytes int) {
	if c.done || prefixBytes < 0 || prefixBytes >= len(c.resumeKey) {
		return
	}
	value, _, ok := ReadCanonicalIndexInt(c.resumeKey[prefixBytes:])
	// Legacy tables without a unique index can project integers as
	// float64. Beyond this interval distinct keys can tie in SQL order.
	if !ok || value <= -1<<53 || value >= 1<<53 {
		return
	}
	end := append(bytes.Clone(c.resumeKey[:prefixBytes+numericComponentLen]), 0xff)
	if len(c.interval.EndKey) == 0 || bytes.Compare(end, c.interval.EndKey) < 0 {
		c.interval.EndKey = end
	}
}

// NextBatch returns up to limit decoded rows and advances the cursor. A
// filtered batch can be empty before EOF. Use Done to detect completion.
func (c *PagedRowCursor) NextBatch(limit int) ([][]any, error) {
	if c == nil || c.done {
		return nil, nil
	}
	if l := c.locator; l != nil {
		if limit <= 0 {
			return nil, fmt.Errorf("index lookup batch limit must be positive")
		}
		n := min(limit, len(c.rowIDs))
		rows, err := l.page.ReadIndexRows(l.tableRoot, l.indexName, c.rowIDs[:n], c.decodeJSON)
		if err != nil {
			return nil, err
		}
		c.rowIDs = c.rowIDs[n:]
		c.done = len(c.rowIDs) == 0
		return rows, nil
	}
	if c.interval.IndexName == "" {
		rows, nextKey, done, err := c.backend.page.ScanTableRowsBatch(c.tenant, c.table, c.resumeKey, limit)
		if err != nil {
			return nil, err
		}
		c.resumeKey = nextKey
		c.done = done
		return rows, nil
	}

	rows, nextKey, nextSkip, done, err := c.backend.page.ScanRangeRowsBatch(c.interval, c.resumeKey, c.resumeSkip, limit)
	if err != nil {
		return nil, err
	}
	c.resumeKey = nextKey
	c.resumeSkip = nextSkip
	c.done = done
	return rows, nil
}

// Done reports whether the cursor has reached EOF, including any pending
// row IDs from the last index batch.
func (c *PagedRowCursor) Done() bool {
	return c == nil || (c.done && len(c.rowIDs) == 0)
}

// NextProjectedBatch is the read-only stream variant of NextBatch. Each
// cursor uses one iteration method throughout its lifetime. Release all
// pager locks and detach BLOBs before a slow consumer can block the stream.
func (c *PagedRowCursor) NextProjectedBatch(ctx context.Context, columns []bool, limit int) ([][]any, error) {
	if c.Done() {
		return nil, nil
	}
	if limit <= 0 {
		return nil, fmt.Errorf("scan batch limit must be positive")
	}
	if c.locator != nil || !c.backend.IsReadOnly() {
		// Key-list cursors supply their own document decoder.
		return c.NextBatch(limit)
	}
	tenant, table := c.tenant, c.table
	indexed := c.interval.IndexName != ""
	if indexed {
		tenant, table = c.interval.Tenant, c.interval.Table
		if len(c.rowIDs) == 0 {
			ids, err := c.NextRowIDs(make([]int64, limit))
			if err != nil || len(ids) == 0 {
				return nil, err
			}
			c.rowIDs = ids
		}
	}
	meta, err := c.backend.indexCatalog(tenant, table)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return nil, fmt.Errorf("scan rows: no such table %s/%s", tenant, table)
	}
	// Match NextBatch's integer decoding, including legacy stream values.
	scan := pager.RowProjection{
		Root: meta.tableRoot, Width: meta.width, Columns: columns,
		FirstID: c.firstID, RowIDs: c.rowIDs,
	}
	if !indexed {
		if c.window == nil {
			c.window = new(pager.RowScanWindow)
		}
		scan.Cursor = c.window
	}
	rows := make([][]any, 0, limit)
	// A single row may exceed the target. Leave any unconsumed index
	// positions on the cursor, even when the index itself reached EOF.
	const target = 256 << 10
	size := 0
	full := false
	err = c.backend.page.ScanProjectedRows(ctx, scan, func(id int, raw []any) (bool, error) {
		row := slices.Clone(raw)
		for i, value := range row {
			switch v := value.(type) {
			case []byte:
				row[i] = slices.Clone(v)
			case []float64:
				row[i] = slices.Clone(v)
			}
		}
		rows = append(rows, row)
		size += estimateRowBytes(row) + 16*len(row)
		full = len(rows) == limit || size >= target
		if !indexed {
			if id == math.MaxInt {
				full = false
				return false, nil
			}
			c.firstID = id + 1
		}
		return !full, nil
	})
	if err != nil {
		return nil, err
	}
	if indexed {
		c.rowIDs = c.rowIDs[len(rows):]
	} else {
		c.done = !full
		if c.done {
			c.window = nil
		}
	}
	return rows, nil
}
