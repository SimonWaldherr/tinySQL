package pager

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
)

// VectorPredicate tests a single column before the embedding is decoded.
// EqualText is an optional shortcut for bytewise equality on text cells.
// Match must also handle values of other storage types in the same column.
type VectorPredicate struct {
	Column    int
	Match     func(any) bool
	EqualText *string
}

// VectorScanFilter is private to one scan. Predicates are ANDed in column
// order. A nil ID list scans the table, an empty list selects no rows.
type VectorScanFilter struct {
	Predicates []VectorPredicate
	RowIDs     []int64 // sorted, unique physical IDs from a stable index
}

// ScanVectorColumn visits vectors in physical row order. Both slice arguments
// are borrowed only for the call. A visit must not reenter the backend.
func (pb *PageBackend) ScanVectorColumn(ctx context.Context, root PageID, column, dims int, filter VectorScanFilter, visit func(int, []float64, []byte, string)) error {
	if ctx != nil && ctx.Err() != nil {
		return context.Cause(ctx)
	}
	pb.mu.RLock()
	defer pb.mu.RUnlock()

	tree := NewBTree(pb.pager, root)
	var vector []float64
	var scanErr error
	visitRow := func(key, row []byte, _ bool) bool {
		if ctx != nil && ctx.Err() != nil {
			scanErr = context.Cause(ctx)
			return false
		}
		if len(key) != 8 || binary.BigEndian.Uint64(key) > math.MaxInt {
			scanErr = fmt.Errorf("invalid vector row ID")
			return false
		}
		id := int(ParseRowKey(key))
		tag, payload, err := vectorColumnPayload(row, column, filter.Predicates)
		if err != nil {
			scanErr = fmt.Errorf("read vector row %d: %w", id, err)
			return false
		}
		switch tag {
		case tagBytes, tagLongBytes:
			if len(payload)%4 == 0 && len(payload)/4 == dims {
				visit(id, nil, payload, "")
			}
		case tagVecF64:
			if len(payload)/8 != dims {
				break
			}
			if vector == nil {
				vector = make([]float64, dims)
			}
			for j := range vector {
				vector[j] = math.Float64frombits(binary.LittleEndian.Uint64(payload[8*j:]))
			}
			visit(id, vector, nil, "")
		case tagString, tagLongString:
			visit(id, nil, nil, string(payload))
		}
		return true
	}

	scratch := pb.pager.rowScanScratch(ctx, filter.RowIDs == nil)
	defer scratch.releaseWindow()
	scratch.keepColumn = func(i int) bool {
		if i == column {
			return true
		}
		for _, pred := range filter.Predicates {
			if i == pred.Column {
				return true
			}
		}
		return false
	}
	if filter.RowIDs != nil {
		lookup := tree.rowLookup(filter.RowIDs)
		defer lookup.finishRowLookup()
		for _, id := range filter.RowIDs {
			_, err := lookup.visitIndexedRow(id, "vector scan", &scratch, func(row []byte, owned bool) error {
				visitRow(RowKey(id), row, owned)
				return scanErr
			})
			if err != nil {
				return err
			}
		}
		return nil
	}

	err := tree.scanRangeWithScratch(RowKey(0), nil, nil, &scratch, visitRow)
	if scanErr != nil {
		return scanErr
	}
	return err
}

// Validate field boundaries even after the requested vector. Rows predating
// a column addition can be shorter than the schema and simply have no match.
func vectorColumnPayload(data []byte, column int, predicates []VectorPredicate) (byte, []byte, error) {
	if len(data) < 2 {
		return 0, nil, fmt.Errorf("row data too short")
	}
	var tag byte
	var payload []byte
	off := 2
	for i := range int(binary.LittleEndian.Uint16(data)) {
		if off >= len(data) {
			return 0, nil, fmt.Errorf("unexpected end of row at column %d", i)
		}
		t := data[off]
		value, next, err := rowFieldPayload(data, off+1, i, t)
		if err != nil {
			return 0, nil, err
		}
		switch t {
		case tagJSON:
			if !json.Valid(value) {
				return 0, nil, fmt.Errorf("invalid JSON at column %d", i)
			}
		case tagBSON:
			if _, err := decodeBSONCell(value); err != nil {
				return 0, nil, err
			}
		}
		for len(predicates) != 0 && predicates[0].Column == i {
			match, err := predicates[0].matches(t, value)
			if err != nil {
				return 0, nil, err
			}
			if !match {
				break
			}
			predicates = predicates[1:]
		}
		if i == column {
			tag, payload = t, value
		}
		off = next
	}
	if off != len(data) {
		return 0, nil, fmt.Errorf("trailing data after row: %d bytes", len(data)-off)
	}
	// A rejected predicate or an absent column leaves a pending check.
	if len(predicates) != 0 {
		return tagNil, nil, nil
	}
	return tag, payload, nil
}

func (p VectorPredicate) matches(tag byte, payload []byte) (bool, error) {
	if p.EqualText != nil && (tag == tagString || tag == tagLongString) {
		return string(payload) == *p.EqualText, nil
	}
	// Keep integer IDs exact even above 2^53. The cell cannot escape the read.
	cell, err := decodeRowField(tag, payload, false, true)
	if err != nil {
		return false, err
	}
	return p.Match(cell), nil
}
