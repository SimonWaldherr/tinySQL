package mbfile

import (
	"bytes"
	"cmp"
	"context"
)

type node struct {
	page, pointers   []byte
	count, firstCell int
	right            uint32
	index, interior  bool
}

func (f *file) node(ctx context.Context, id uint32, index bool) (node, error) {
	p, err := f.get(ctx, id)
	if err != nil {
		return node{}, err
	}
	h := p
	if id == 1 {
		h = p[100:]
	}
	tag := h[0]
	if (index && tag != 2 && tag != 10) || (!index && tag != 5 && tag != 13) {
		return node{}, errCorrupt
	}
	t := node{page: p, count: int(be.Uint16(h[3:])), index: index, interior: tag < 8}
	start := 8
	if t.interior {
		start = 12
		t.right = be.Uint32(h[8:])
		if t.right == 0 {
			return node{}, errCorrupt
		}
	}
	if start+2*t.count > len(h) {
		return node{}, errCorrupt
	}
	t.pointers = h[start : start+2*t.count]
	t.firstCell = len(p) - len(h) + start + 2*t.count
	return t, nil
}

func (t node) cell(i int) (uint32, []byte, error) {
	off := int(be.Uint16(t.pointers[2*i:]))
	if off < t.firstCell || off >= len(t.page) {
		return 0, nil, errCorrupt
	}
	b := t.page[off:]
	if !t.interior {
		return 0, b, nil
	}
	if len(b) < 5 || be.Uint32(b) == 0 {
		return 0, nil, errCorrupt
	}
	return be.Uint32(b), b[4:], nil
}

// readRecord decodes a table leaf or index cell into reusable scratch space.
// When the requested prefix fits locally, defer reading overflow pages
// until the caller knows the key matches or the zoom level is wanted.
func (f *file) readRecord(ctx context.Context, b []byte, index bool, dst record, prefix int) (int64, int, bool, error) {
	size, b, err := number(b)
	if err != nil {
		return 0, 0, false, err
	}
	var id uint64
	if !index {
		id, b, err = number(b)
		if err != nil {
			return 0, 0, false, err
		}
	}
	raw, overflow, err := f.localPayload(b, size, index)
	if err != nil {
		return 0, 0, false, err
	}
	if overflow != 0 {
		if prefix > 0 && prefix <= len(dst) {
			if n, e := decode(raw, dst[:prefix], false, true); e == nil && n == prefix {
				return int64(id), n, true, nil
			}
		}
		raw, err = f.overflow(ctx, raw, overflow, size)
		if err != nil {
			return 0, 0, false, err
		}
	}
	n, err := decode(raw, dst, overflow != 0, false)
	return int64(id), n, false, err
}

func compare(a, b value) (int, error) {
	if a.kind != b.kind {
		return 0, errCorrupt
	}
	switch a.kind {
	case 'i':
		return cmp.Compare(a.i, b.i), nil
	case 't', 'b':
		return bytes.Compare(a.b, b.b), nil
	}
	return 0, errCorrupt
}

// Index interior cells contain real records. Table interior keys only
// bound the left subtree, inclusive of the separator rowid.
func (f *file) find(ctx context.Context, id uint32, index bool, dst record, desc uint8, key ...value) (int, bool, error) {
	for depth := 0; depth < 32; depth++ {
		t, err := f.node(ctx, id, index)
		if err != nil {
			return 0, false, err
		}
		next := t.right
		lo, hi := 0, t.count
		for lo < hi {
			mid := (lo + hi) / 2
			left, b, err := t.cell(mid)
			if err != nil {
				return 0, false, err
			}
			var order int
			if index {
				_, n, partial, err := f.readRecord(ctx, b, true, dst, len(key))
				if err != nil {
					return 0, false, err
				}
				if n < len(key) {
					return 0, false, errCorrupt
				}
				for j, k := range key {
					order, err = compare(dst[j], k)
					if err != nil {
						return 0, false, err
					}
					if order != 0 {
						if desc&(1<<j) != 0 {
							order = -order
						}
						break
					}
				}
				if order == 0 {
					if partial {
						_, n, _, err = f.readRecord(ctx, b, true, dst, 0)
					}
					return n, err == nil, err
				}
			} else {
				tail := b
				if !t.interior {
					_, tail, err = number(b)
					if err != nil {
						return 0, false, err
					}
				}
				v, _, err := number(tail)
				if err != nil {
					return 0, false, err
				}
				order = cmp.Compare(int64(v), key[0].i)
				if order == 0 && !t.interior {
					_, n, _, err := f.readRecord(ctx, b, false, dst, 0)
					return n, err == nil, err
				}
			}
			if order < 0 {
				lo = mid + 1
			} else {
				hi = mid
				next = left
			}
		}
		if !t.interior {
			return 0, false, nil
		}
		id = next
	}
	return 0, false, errCorrupt
}

type prefixFilter struct {
	length int
	skip   func(record) bool
}

// walk scans the B-tree in key order. Bound malformed graphs by both the
// current path and file size without a visited map proportional to the file.
func (f *file) walk(ctx context.Context, root uint32, index bool, dst record, filter prefixFilter, visit func(int64, int) error) error {
	var path [32]uint32
	leftPages := f.pages
	var prior int64
	first := true
	var walk func(uint32, int) error
	walk = func(id uint32, depth int) error {
		if depth >= len(path) || leftPages == 0 {
			return errCorrupt
		}
		for _, p := range path[:depth] {
			if p == id {
				return errCorrupt
			}
		}
		path[depth] = id
		leftPages--
		t, err := f.node(ctx, id, index)
		if err != nil {
			return err
		}
		for i := 0; i < t.count; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			left, b, err := t.cell(i)
			if err != nil {
				return err
			}
			if t.interior {
				if err = walk(left, depth+1); err != nil {
					return err
				}
				if !index {
					continue
				}
			}
			rowid, n, partial, err := f.readRecord(ctx, b, index, dst, filter.length)
			if err != nil {
				return err
			}
			if !index && !first && rowid <= prior {
				return errCorrupt
			}
			prior, first = rowid, false
			if partial {
				if filter.skip(dst[:n]) {
					continue
				}
				_, n, _, err = f.readRecord(ctx, b, index, dst, 0)
				if err != nil {
					return err
				}
			}
			if err = visit(rowid, n); err != nil {
				return err
			}
		}
		if t.interior {
			return walk(t.right, depth+1)
		}
		return ctx.Err()
	}
	return walk(root, 0)
}
