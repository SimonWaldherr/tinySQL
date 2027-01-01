package storage

import (
	"fmt"
	"math"
	"slices"
)

// Pack all indexes into one byte slice. Record offsets while appending:
// any growth can move the backing array, invalidating earlier key views.
type appendKeyBuffer struct {
	data []byte
	ends []int
	keys [][]byte
}

func (b *appendKeyBuffer) encode(meta *Table, rows [][]any) (map[string][][]byte, error) {
	out := make(map[string][][]byte, len(meta.Indexes))
	if len(meta.Indexes) > 0 && len(rows) > math.MaxInt/len(meta.Indexes) {
		return nil, fmt.Errorf("too many index keys in append batch")
	}
	n := len(meta.Indexes) * len(rows)
	b.keys = slices.Grow(b.keys, n)[:n]
	b.ends = slices.Grow(b.ends, n)
	for _, idx := range meta.Indexes {
		var local [8]int
		positions := local[:0]
		for _, col := range idx.Columns {
			pos, err := meta.ColIndex(col)
			if err != nil {
				return nil, fmt.Errorf("index %q: %w", idx.Name, err)
			}
			positions = append(positions, pos)
		}
		start := len(b.ends)
		for i, row := range rows {
			if len(row) < len(positions) {
				return nil, fmt.Errorf("index %q: row has %d values for %d index columns", idx.Name, len(row), len(positions))
			}
			begin := len(b.data)
			for k, pos := range positions {
				if pos >= len(row) {
					return nil, fmt.Errorf("index %q: row lacks indexed column %q", idx.Name, idx.Columns[k])
				}
				b.data = appendCanonicalIndexValue(b.data, row[pos])
			}
			b.ends = append(b.ends, len(b.data))
			if i == 0 {
				b.data = slices.Grow(b.data, min(len(rows)-1, 4096)*min(len(b.data)-begin, 64))
			}
		}
		out[idx.Name] = b.keys[start:len(b.ends):len(b.ends)]
	}
	start := 0
	for i, end := range b.ends {
		b.keys[i] = b.data[start:end:end]
		start = end
	}
	return out, nil
}

func (b *appendKeyBuffer) release(backend *PagedIndexBackend) {
	// Limit retained capacity independently of batch size. Encoded text
	// and binary keys may contain sensitive values.
	// Budget one slice header and one offset per key at 64-bit widths.
	retained := int64(cap(b.data)) + 24*int64(cap(b.keys)) + 8*int64(cap(b.ends))
	if retained > min(512<<10, backend.memoryLimitBytes/16) {
		return
	}
	clear(b.data)
	clear(b.keys)
	b.data, b.ends, b.keys = b.data[:0], b.ends[:0], b.keys[:0]
	backend.appendScratch.CompareAndSwap(nil, b)
}
