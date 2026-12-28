//go:build cgo

package main

import (
	"encoding/binary"
	"fmt"
	"math"
)

// Packed records are little-endian and have no padding. Validate the entire
// input before executing the first row, as for JSON parameter batches.
func executePacked(id uint64, query string, data []byte, dimensions uint32) (response, error) {
	return withStatement(id, func(d *database) (response, error) {
		stride := 24
		if dimensions != 0 {
			if uint64(dimensions) > (math.MaxInt-8)/4 {
				return response{}, fmt.Errorf("embedding width overflows record size")
			}
			stride = 8 + int(dimensions)*4
		}
		if len(data)%stride != 0 {
			return response{}, fmt.Errorf("packed batch: expected whole %d-byte records", stride)
		}
		count := len(data) / stride
		if count == 0 {
			return response{}, nil
		}
		// All exponent bits set denotes infinity or NaN in either format.
		const exponent64 = 0x7ff0000000000000
		const exponent32 = 0x7f800000
		for i := range count {
			payload := data[i*stride+8 : (i+1)*stride]
			if dimensions == 0 {
				for _, off := range [...]int{0, 8} {
					if binary.LittleEndian.Uint64(payload[off:])&exponent64 == exponent64 {
						return response{}, fmt.Errorf("row %d: non-finite coordinate", i)
					}
				}
			} else {
				for off := 0; off < len(payload); off += 4 {
					if binary.LittleEndian.Uint32(payload[off:])&exponent32 == exponent32 {
						return response{}, fmt.Errorf("row %d: non-finite embedding component %d", i, off/4)
					}
				}
			}
		}

		// database/sql consumes each argument list synchronously. The driver's
		// parameter checker detaches BLOBs before the next record is bound.
		var args [3]any
		return runBatch(d, query, count, func(i int) []any {
			row := data[i*stride : (i+1)*stride : (i+1)*stride]
			args[0] = int64(binary.LittleEndian.Uint64(row))
			if dimensions != 0 {
				args[1] = row[8:]
				return args[:2]
			}
			args[1] = math.Float64frombits(binary.LittleEndian.Uint64(row[8:]))
			args[2] = math.Float64frombits(binary.LittleEndian.Uint64(row[16:]))
			return args[:]
		})
	})
}
