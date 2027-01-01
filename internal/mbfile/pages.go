// Package mbfile reads finalized SQLite tables and MBTiles archives.
// It never evaluates SQL. See https://sqlite.org/fileformat2.html sections 1–2.
package mbfile

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"sync/atomic"
)

var errCorrupt = errors.New("sqlite: invalid database page or record")
var be = binary.BigEndian

type page struct {
	id   uint32
	data []byte
}

// Pages are immutable once published. Replacing a slot cannot invalidate
// an outstanding record or a key used by a nested image lookup.
type pageCache []struct {
	current   atomic.Pointer[page]
	candidate atomic.Uint32
}

type pageSource interface {
	io.ReaderAt
	io.Closer
}

type file struct {
	points pointIndex
	window []byte
	probe  *[]byte // private scratch for a single B-tree descent
	// Non-nil only on cursors that lend a record until the next read.
	recordBuf []byte
	scanPath  *[32]page // private to a streaming cursor
	pageSource
	size                       int
	pages                      uint32
	cache                      pageCache
	applicationID, userVersion int32
}

// SnapshotInfo checks whether an archive can be read without interpreting
// sidecars. Keep the file immutable for the lifetime of the reader.
func SnapshotInfo(path string) (os.FileInfo, error) {
	for _, suffix := range []string{"-wal", "-journal"} {
		st, err := os.Stat(path + suffix)
		if err == nil && st.Size() != 0 {
			return nil, errors.New("sqlite: finalize database before reading")
		}
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
	}
	st, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() == 0 {
		return nil, errCorrupt
	}
	return st, nil
}

func openFile(path string) (*file, error) {
	st, err := SnapshotInfo(path)
	if err != nil {
		return nil, err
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
	// A small archive never needs more cache slots than it has pages.
	slots := min(count, uint32((4<<20)/size))
	return &file{
		pageSource: f, size: size, pages: count, cache: make(pageCache, slots),
		applicationID: int32(be.Uint32(h[68:])), userVersion: int32(be.Uint32(h[60:])),
	}, nil
}

// get reports whether the page borrows mutable cursor storage.
func (f *file) get(ctx context.Context, id uint32, scratch *[]byte) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if id == 0 || id > f.pages {
		return nil, false, errCorrupt
	}
	slot := &f.cache[id%uint32(len(f.cache))]
	p := slot.current.Load()
	if p != nil && p.id == id {
		return p.data, false, nil
	}
	// One-off lookups in large tables should not evict popular pages.
	// On a collision, promote a page on its second miss in this slot.
	// The hint can race with another miss without affecting correctness.
	var b []byte
	transient := scratch != nil && p != nil && slot.candidate.Load() != id
	if transient {
		// A point probe may transfer its buffer to the index. Do not
		// pin a larger page borrowed from another reader in the pool.
		if cap(*scratch) < f.size || (f.points != nil && scratch == f.probe && cap(*scratch) > f.size) {
			*scratch = make([]byte, f.size)
		}
		b = (*scratch)[:f.size]
	} else {
		b = make([]byte, f.size)
	}
	if _, err := f.ReadAt(b, int64(id-1)*int64(f.size)); err != nil {
		return nil, false, err
	}
	if transient {
		slot.candidate.Store(id)
	} else {
		slot.current.Store(&page{id, b})
		slot.candidate.Store(0)
	}
	return b, transient, nil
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

// localPayload separates the bytes on this page from the optional
// overflow chain. Table leaves and index cells have different limits.
func (f *file) localPayload(b []byte, n uint64, index bool) ([]byte, uint32, error) {
	if n == 0 || n > 32<<20 || n > uint64(f.pages)*uint64(f.size) {
		return nil, 0, errCorrupt
	}
	limit := f.size - 35
	if index {
		limit = (f.size-12)*64/255 - 23
	}
	if int(n) <= limit {
		if int(n) > len(b) {
			return nil, 0, errCorrupt
		}
		return b[:n], 0, nil
	}
	minLocal := (f.size-12)*32/255 - 23
	local := minLocal + (int(n)-minLocal)%(f.size-4)
	if local > limit {
		local = minLocal
	}
	if len(b) < local+4 {
		return nil, 0, errCorrupt
	}
	id := be.Uint32(b[local:])
	if id < 2 || id > f.pages {
		return nil, 0, errCorrupt
	}
	return b[:local], id, nil
}

func (f *file) overflow(ctx context.Context, local []byte, id uint32, n uint64) ([]byte, error) {
	// Bound retained scratch even if an archive contains a very large tile.
	const reuseLimit = 1 << 20
	var data []byte
	if f.recordBuf != nil && n <= reuseLimit {
		if cap(f.recordBuf) < int(n) {
			f.recordBuf = make([]byte, min(reuseLimit, max(int(n), 2*cap(f.recordBuf))))
		}
		data = f.recordBuf[:n]
	} else {
		data = make([]byte, n)
	}
	pos := copy(data, local)
	if err := f.readOverflow(ctx, id, data[pos:]); err != nil {
		return nil, err
	}
	return data, nil
}

type value struct {
	owned bool // assembled overflow record, never aliases a cached page
	kind  byte // i integer, f real (bits in i), t text, b blob, zero NULL
	i     int64
	b     []byte
}
type record []value

func decode(b []byte, r record, owned, prefix bool) (int, error) {
	n, h, err := number(b)
	if err != nil || n > uint64(len(b)) || int(n) < len(b)-len(h) {
		return 0, errCorrupt
	}
	h = h[:int(n)-(len(b)-len(h))]
	b = b[n:]
	ncols := 0
	for len(h) > 0 {
		i := ncols
		if i >= len(r) {
			if prefix {
				return i, nil
			}
			return 0, errCorrupt
		}
		ncols++
		t, rest, err := number(h)
		if err != nil {
			return 0, err
		}
		h = rest
		switch {
		case t == 0:
			r[i] = value{}
		case t <= 6:
			size := [7]int{0, 1, 2, 3, 4, 6, 8}[t]
			if len(b) < size {
				return 0, errCorrupt
			}
			x := int64(int8(b[0]))
			for _, c := range b[1:size] {
				x = x<<8 | int64(c)
			}
			r[i] = integer(x)
			b = b[size:]
		case t == 7:
			if len(b) < 8 {
				return 0, errCorrupt
			}
			x := be.Uint64(b)
			if math.IsNaN(math.Float64frombits(x)) {
				return 0, errCorrupt
			}
			r[i] = value{kind: 'f', i: int64(x)}
			b = b[8:]
		case t == 8 || t == 9:
			r[i] = integer(int64(t - 8))
		case t >= 12:
			size := (t - 12) / 2
			if size > uint64(len(b)) {
				return 0, errCorrupt
			}
			r[i] = value{kind: "bt"[t%2], b: b[:size:size], owned: owned}
			b = b[size:]
		default:
			return 0, errCorrupt
		}
	}
	if len(b) != 0 {
		return 0, errCorrupt
	}
	return ncols, nil
}

func integer(n int64) value { return value{kind: 'i', i: n} }
