package pager

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
)

// ScanVectorColumn visits vectors in physical row order. Both slice arguments
// are borrowed only for the call. A visit must not reenter the backend.
func (pb *PageBackend) ScanVectorColumn(ctx context.Context, root PageID, column, dims int, visit func(int, []float64, []byte, string)) error {
	if ctx != nil && ctx.Err() != nil {
		return context.Cause(ctx)
	}
	pb.mu.RLock()
	defer pb.mu.RUnlock()

	tree := NewBTree(pb.pager, root)
	scratch := pb.pager.auditOverflowScratch()
	var vector []float64
	var scanErr error
	err := tree.scanRangeWithScratch(RowKey(0), nil, nil, &scratch, func(key, row []byte, _ bool) bool {
		if ctx != nil && ctx.Err() != nil {
			scanErr = context.Cause(ctx)
			return false
		}
		if len(key) != 8 || binary.BigEndian.Uint64(key) > math.MaxInt {
			scanErr = fmt.Errorf("invalid vector row ID")
			return false
		}
		id := int(ParseRowKey(key))
		tag, payload, err := vectorColumnPayload(row, column)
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
	})
	if scanErr != nil {
		return scanErr
	}
	return err
}

// Validate field boundaries even after the requested vector. Rows predating
// a column addition can be shorter than the schema and simply have no match.
func vectorColumnPayload(data []byte, column int) (byte, []byte, error) {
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
		if i == column {
			tag, payload = t, value
		}
		off = next
	}
	if off != len(data) {
		return 0, nil, fmt.Errorf("trailing data after row: %d bytes", len(data)-off)
	}
	return tag, payload, nil
}
