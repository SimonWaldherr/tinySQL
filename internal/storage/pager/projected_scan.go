package pager

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
)

// RowProjection selects fields from a stable table. A nil mask selects
// every column. A nil RowIDs slice requests a sequential scan.
type RowProjection struct {
	Root      PageID
	Width     int
	HasUnique bool
	Columns   []bool
	RowIDs    []int64
	FirstID   int            // inclusive lower bound for sequential scans
	Cursor    *RowScanWindow // optional private scratch across small sequential batches
}

// RowScanWindow carries verified, immutable leaf data across cursor batches.
// One consumer owns it. It holds no pins or pager locks between reads.
type RowScanWindow struct {
	owner *Pager
	leaf  pageReadWindow
}

// ScanProjectedRows lends one decoded row at a time under the pager read
// lock. Skipped fields still undergo framing and document validation.
func (pb *PageBackend) ScanProjectedRows(ctx context.Context, scan RowProjection, visit func(int, []any) (bool, error)) error {
	if ctx != nil && ctx.Err() != nil {
		return context.Cause(ctx)
	}
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	tree := NewBTree(pb.pager, scan.Root)
	scratch := pb.pager.rowScanScratch(ctx, scan.RowIDs == nil && scan.Cursor == nil)
	defer scratch.releaseWindow()
	if w := scan.Cursor; w != nil && scan.RowIDs == nil && pb.pager.limits.adaptive && pb.pager.useReadAhead() {
		if w.owner != pb.pager {
			*w = RowScanWindow{owner: pb.pager, leaf: pageReadWindow{leafOnly: true}}
		}
		scratch.leafWindow = &w.leaf
	}
	if scan.Columns != nil {
		scratch.keepColumn = func(i int) bool {
			return i < len(scan.Columns) && scan.Columns[i]
		}
	}
	row := make([]any, scan.Width)
	exact := pb.config.CompactIntegerRows || scan.HasUnique
	consume := func(id int, data []byte) (bool, error) {
		if ctx != nil && ctx.Err() != nil {
			return false, context.Cause(ctx)
		}
		if err := decodeProjectedRow(data, row, scan.Columns, exact); err != nil {
			return false, fmt.Errorf("read row %d: %w", id, err)
		}
		return visit(id, row)
	}
	if scan.RowIDs != nil {
		lookup := tree.rowLookup(scan.RowIDs)
		defer lookup.finishRowLookup()
		for _, id := range scan.RowIDs {
			if id < 0 || id > math.MaxInt {
				return fmt.Errorf("invalid table row ID %d", id)
			}
			var more bool
			_, err := lookup.visitIndexedRow(id, "projected scan", &scratch, func(data []byte, _ bool) error {
				var err error
				more, err = consume(int(id), data)
				return err
			})
			if err != nil || !more {
				return err
			}
		}
		return nil
	}
	var visitErr error
	err := tree.scanRangeWithScratch(RowKey(int64(max(scan.FirstID, 0))), nil, nil, &scratch, func(key, data []byte, _ bool) bool {
		if len(key) != 8 || binary.BigEndian.Uint64(key) > math.MaxInt {
			visitErr = fmt.Errorf("invalid table row ID")
			return false
		}
		var more bool
		more, visitErr = consume(int(ParseRowKey(key)), data)
		return more && visitErr == nil
	})
	if visitErr != nil {
		return visitErr
	}
	return err
}

func decodeProjectedRow(data []byte, row []any, columns []bool, exactIntegers bool) error {
	if len(data) < 2 {
		return fmt.Errorf("row data too short")
	}
	clear(row)
	off := 2
	for i := range int(binary.LittleEndian.Uint16(data)) {
		if off >= len(data) {
			return fmt.Errorf("unexpected end of row at column %d", i)
		}
		tag := data[off]
		payload, next, err := rowFieldPayload(data, off+1, i, tag)
		if err != nil {
			return err
		}
		off = next
		want := i < len(row) && (columns == nil || i < len(columns) && columns[i])
		if want || tag == tagJSON || tag == tagBSON {
			value, err := decodeRowField(tag, payload, false, exactIntegers)
			if err != nil {
				return fmt.Errorf("column %d: %w", i, err)
			}
			if want {
				row[i] = value
			}
		}
	}
	if off != len(data) {
		return fmt.Errorf("trailing data after row: %d bytes", len(data)-off)
	}
	return nil
}
