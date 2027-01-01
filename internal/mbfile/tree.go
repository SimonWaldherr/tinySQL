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

func (f *file) node(ctx context.Context, id uint32, index bool, scratch *[]byte) (node, error) {
	var set *indexSet
	if len(f.points) > 0 && scratch != nil {
		if err := ctx.Err(); err != nil {
			return node{}, err
		}
		set = f.points.set(id)
		if e := set.lookup(id); e != nil {
			if e.tree.index != index {
				return node{}, errCorrupt
			}
			return e.tree, nil
		}
	}
	p, borrowed, err := f.get(ctx, id, scratch)
	if err != nil {
		return node{}, err
	}
	n, err := decodeNode(p, id, index)
	if err == nil && set != nil && (index || n.interior) {
		// A transient page must leave the scratch pool before publication.
		// General-cache pages are already immutable.
		if borrowed {
			*scratch = nil
		}
		set.store(id, n)
	}
	return n, err
}

func decodeNode(p []byte, id uint32, index bool) (node, error) {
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
	n, err := decode(raw, dst, overflow != 0 && f.recordBuf == nil, false)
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

// A rowidCursor belongs to one table. Sorted index hits often occupy
// adjacent cells, so check the next cell before descending from the root.
type rowidCursor struct {
	leaf node
	next int
}

func (c *rowidCursor) find(ctx context.Context, f *file, root uint32, key int64, dst record) (int, bool, error) {
	if c != nil && c.next < c.leaf.count {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		_, b, err := c.leaf.cell(c.next)
		if err != nil {
			return 0, false, err
		}
		id, err := c.leaf.rowid(b)
		if err != nil {
			return 0, false, err
		}
		if id == key {
			c.next++
			_, n, _, err := f.readRecord(ctx, b, false, dst, 0)
			return n, err == nil, err
		}
	}
	return f.seek(ctx, root, false, dst, 0, c, integer(key))
}

func (t node) rowid(b []byte) (int64, error) {
	if !t.interior {
		_, tail, err := number(b)
		if err != nil {
			return 0, err
		}
		b = tail
	}
	v, _, err := number(b)
	return int64(v), err
}

func (f *file) find(ctx context.Context, id uint32, index bool, dst record, desc uint8, key ...value) (int, bool, error) {
	return f.seek(ctx, id, index, dst, desc, nil, key...)
}

// Index interior cells contain real records. Table interior keys only
// bound the left subtree, inclusive of the separator rowid.
func (f *file) seek(ctx context.Context, id uint32, index bool, dst record, desc uint8, cursor *rowidCursor, key ...value) (int, bool, error) {
	for depth := 0; depth < 32; depth++ {
		var t node
		var err error
		if cursor != nil {
			t, err = f.walkNode(ctx, id, index, depth)
		} else {
			t, err = f.node(ctx, id, index, f.probe)
		}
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
				v, err := t.rowid(b)
				if err != nil {
					return 0, false, err
				}
				order = cmp.Compare(v, key[0].i)
				if order == 0 && !t.interior {
					if cursor != nil {
						cursor.leaf, cursor.next = t, mid+1
					}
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

// Streaming cursors never keep a page-backed field after visiting a row.
// One buffer per level keeps parents alive across child visits and prevents
// a full scan from displacing the pages used for nested index probes.
func (f *file) walkNode(ctx context.Context, id uint32, index bool, depth int) (node, error) {
	if f.scanPath == nil {
		return f.node(ctx, id, index, nil)
	}
	if err := ctx.Err(); err != nil {
		return node{}, err
	}
	if id == 0 || id > f.pages {
		return node{}, errCorrupt
	}
	// The index walk finishes before sorted table probes start. Both
	// phases can reuse the same buffers, keeping only the latest page at each depth.
	slot := &f.scanPath[depth]
	if slot.id != id {
		if slot.data == nil {
			slot.data = make([]byte, f.size)
		}
		slot.id = 0
		if _, err := f.ReadAt(slot.data, int64(id-1)*int64(f.size)); err != nil {
			return node{}, err
		}
		slot.id = id
	}
	return decodeNode(slot.data, id, index)
}

type prefixFilter struct {
	length int
	skip   func(record) bool
	bounds *keyBounds
}

// keyBounds describes an inclusive interval for the leading integer key
// of an index B-tree. Both ends are in physical traversal order.
type keyBounds struct {
	first, last int64
	desc        bool
}

// boundary finds the first cell at or past a lower bound, or strictly
// past an upper bound. Only the leading field is needed for either search.
func (f *file) boundary(ctx context.Context, t node, dst record, key int64, desc, upper bool) (int, error) {
	lo, hi := 0, t.count
	for lo < hi {
		mid := (lo + hi) / 2
		_, b, err := t.cell(mid)
		if err != nil {
			return 0, err
		}
		_, n, _, err := f.readRecord(ctx, b, true, dst, 1)
		if err != nil {
			return 0, err
		}
		if n == 0 || dst[0].kind != 'i' {
			return 0, errCorrupt
		}
		order := cmp.Compare(dst[0].i, key)
		if desc {
			order = -order
		}
		if order < 0 || (upper && order == 0) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

// walk scans the B-tree in key order. Bound malformed graphs by both the
// current path and file size without a visited map proportional to the file.
func (f *file) walk(ctx context.Context, root uint32, index bool, dst record, filter prefixFilter, visit func(int64, int) error) error {
	var path [32]uint32
	leftPages := f.pages
	var prior int64
	first := true
	var walk func(uint32, int, bool, bool) error
	walk = func(id uint32, depth int, lower, upper bool) error {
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
		t, err := f.walkNode(ctx, id, index, depth)
		if err != nil {
			return err
		}
		// Split only the two boundary paths. Interior cells carry real
		// index entries, and all children between the cuts qualify in full.
		start, end := 0, t.count
		if lower {
			start, err = f.boundary(ctx, t, dst, filter.bounds.first, filter.bounds.desc, false)
			if err != nil {
				return err
			}
		}
		if upper {
			end, err = f.boundary(ctx, t, dst, filter.bounds.last, filter.bounds.desc, true)
			if err != nil {
				return err
			}
		}
		if start > end {
			return errCorrupt
		}
		for i := start; i < end; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			left, b, err := t.cell(i)
			if err != nil {
				return err
			}
			if t.interior {
				if err = walk(left, depth+1, lower && i == start, false); err != nil {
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
			// The first excluded separator still owns the last candidate
			// child on its left, including when no separator matched.
			right := t.right
			if end < t.count {
				right, _, err = t.cell(end)
				if err != nil {
					return err
				}
			}
			return walk(right, depth+1, lower && start == end, upper)
		}
		return ctx.Err()
	}
	bounded := index && filter.bounds != nil
	return walk(root, 0, bounded, bounded)
}
