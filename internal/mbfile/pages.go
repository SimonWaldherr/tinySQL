// Package mbfile reads a restricted set of finalized MBTiles layouts.
// It never evaluates SQL. See https://sqlite.org/fileformat2.html sections 1–2.
package mbfile

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
)

var errCorrupt = errors.New("mbtiles: invalid database page or record")
var be = binary.BigEndian

type page struct {
	id   uint32
	data []byte
}

type file struct {
	*os.File
	size  int
	pages uint32
	cache []page
}

func openFile(path string) (*file, error) {
	for _, suffix := range []string{"-wal", "-journal"} {
		st, err := os.Stat(path + suffix)
		if err == nil && st.Size() != 0 {
			return nil, errors.New("mbtiles: finalize database before reading")
		}
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
	}
	st, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, errCorrupt
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	var h [100]byte
	if _, err = f.ReadAt(h[:], 0); err != nil {
		_ = f.Close()
		return nil, err
	}
	size := int(be.Uint16(h[16:]))
	if size == 1 {
		size = 65536
	}
	// Require standard payload fractions, no reserved bytes and UTF-8.
	if string(h[:16]) != "SQLite format 3\x00" || size < 512 || size&(size-1) != 0 ||
		h[19] < 1 || h[19] > 2 || string(h[20:24]) != "\x00\x40\x20\x20" || be.Uint32(h[56:]) != 1 ||
		st.Size()%int64(size) != 0 || st.Size()/int64(size) > 0xfffffffe {
		_ = f.Close()
		return nil, errCorrupt
	}
	count := uint32(st.Size() / int64(size))
	if be.Uint32(h[24:]) == be.Uint32(h[92:]) && be.Uint32(h[28:]) != 0 && be.Uint32(h[28:]) != count {
		_ = f.Close()
		return nil, errCorrupt
	}
	return &file{File: f, size: size, pages: count, cache: make([]page, (4<<20)/size)}, nil
}

func (f *file) get(ctx context.Context, id uint32) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if id == 0 || id > f.pages {
		return nil, errCorrupt
	}
	slot := &f.cache[id%uint32(len(f.cache))]
	if slot.id != id {
		// Previously returned slices may still be in use during a nested lookup.
		b := make([]byte, f.size)
		if _, err := f.ReadAt(b, int64(id-1)*int64(f.size)); err != nil {
			return nil, err
		}
		*slot = page{id, b}
	}
	return slot.data, nil
}

func number(b []byte) (uint64, []byte, error) {
	var v uint64
	for i, c := range b {
		if i == 8 {
			return v<<8 | uint64(c), b[9:], nil
		}
		v = v<<7 | uint64(c&127)
		if c < 128 {
			return v, b[i+1:], nil
		}
	}
	return 0, nil, errCorrupt
}

// Table leaves and index cells have different local payload limits.
func (f *file) payload(ctx context.Context, b []byte, n uint64, index bool) ([]byte, error) {
	if n == 0 || n > 32<<20 || n > uint64(f.pages)*uint64(f.size) {
		return nil, errCorrupt
	}
	limit := f.size - 35
	if index {
		limit = (f.size-12)*64/255 - 23
	}
	if int(n) <= limit {
		if int(n) > len(b) {
			return nil, errCorrupt
		}
		return b[:n], nil
	}
	minLocal := (f.size-12)*32/255 - 23
	local := minLocal + (int(n)-minLocal)%(f.size-4)
	if local > limit {
		local = minLocal
	}
	if len(b) < local+4 {
		return nil, errCorrupt
	}
	id := be.Uint32(b[local:])
	data := make([]byte, n)
	pos := copy(data, b[:local])
	for pos < len(data) {
		if id < 2 {
			return nil, errCorrupt
		}
		p, err := f.get(ctx, id)
		if err != nil {
			return nil, err
		}
		id = be.Uint32(p)
		pos += copy(data[pos:], p[4:])
	}
	if id != 0 {
		return nil, errCorrupt
	}
	return data, nil
}

type value struct {
	owned bool // assembled overflow record, never aliases a cached page
	kind  byte // i integer, t text, b blob, zero NULL
	i     int64
	b     []byte
}
type record [5]value

func decode(b []byte, cols int) (record, error) {
	var r record
	n, h, err := number(b)
	if err != nil || n > uint64(len(b)) || int(n) < len(b)-len(h) {
		return r, errCorrupt
	}
	h = h[:int(n)-(len(b)-len(h))]
	b = b[n:]
	for i := 0; i < cols; i++ {
		t, rest, err := number(h)
		if err != nil {
			return r, err
		}
		h = rest
		switch {
		case t == 0:
		case t <= 6:
			size := [7]int{0, 1, 2, 3, 4, 6, 8}[t]
			if len(b) < size {
				return r, errCorrupt
			}
			x := int64(int8(b[0]))
			for _, c := range b[1:size] {
				x = x<<8 | int64(c)
			}
			r[i] = integer(x)
			b = b[size:]
		case t == 8 || t == 9:
			r[i] = integer(int64(t - 8))
		case t >= 12:
			size := (t - 12) / 2
			if size > uint64(len(b)) {
				return r, errCorrupt
			}
			r[i] = value{kind: "bt"[t%2], b: b[:size]}
			b = b[size:]
		default:
			return r, errCorrupt
		}
	}
	if len(h) != 0 || len(b) != 0 {
		return r, errCorrupt
	}
	return r, nil
}

func integer(n int64) value { return value{kind: 'i', i: n} }
