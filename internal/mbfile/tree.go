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

func (f *file) row(ctx context.Context, b []byte, cols int) (int64, record, error) {
	size, b, err := number(b)
	if err != nil {
		return 0, record{}, err
	}
	id, b, err := number(b)
	if err != nil {
		return 0, record{}, err
	}
	raw, err := f.payload(ctx, b, size, false)
	if err != nil {
		return 0, record{}, err
	}
	r, err := decode(raw, cols)
	if size > uint64(f.size-35) {
		for i := range r {
			r[i].owned = true
		}
	}
	return int64(id), r, err
}

// Index interior cells contain real records. Table interior keys only
// bound the left subtree, inclusive of the separator rowid.
func (f *file) find(ctx context.Context, id uint32, index bool, cols int, key ...value) (record, bool, error) {
	for depth := 0; depth < 32; depth++ {
		t, err := f.node(ctx, id, index)
		if err != nil {
			return record{}, false, err
		}
		next := t.right
		lo, hi := 0, t.count
		for lo < hi {
			mid := (lo + hi) / 2
			left, b, err := t.cell(mid)
			if err != nil {
				return record{}, false, err
			}
			var order int
			if index {
				size, b, err := number(b)
				if err != nil {
					return record{}, false, err
				}
				raw, err := f.payload(ctx, b, size, true)
				if err != nil {
					return record{}, false, err
				}
				r, err := decode(raw, cols)
				if err != nil {
					return record{}, false, err
				}
				for j, k := range key {
					if k.kind != r[j].kind {
						return record{}, false, errCorrupt
					}
					if k.kind == 'i' {
						order = cmp.Compare(r[j].i, k.i)
					} else {
						order = bytes.Compare(r[j].b, k.b)
					}
					if order != 0 {
						break
					}
				}
				if order == 0 {
					return r, true, nil
				}
			} else {
				tail := b
				if !t.interior {
					_, tail, err = number(b)
					if err != nil {
						return record{}, false, err
					}
				}
				v, _, err := number(tail)
				if err != nil {
					return record{}, false, err
				}
				order = cmp.Compare(int64(v), key[0].i)
				if order == 0 && !t.interior {
					_, r, err := f.row(ctx, b, cols)
					return r, err == nil, err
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
			return record{}, false, nil
		}
		id = next
	}
	return record{}, false, errCorrupt
}

// Only the schema and the small metadata table are scanned.
func (f *file) scan(ctx context.Context, root uint32, visit func(record) error) error {
	seen := make(map[uint32]bool)
	var walk func(uint32, int) error
	walk = func(id uint32, depth int) error {
		if depth >= 32 || seen[id] || len(seen) >= 4096 {
			return errCorrupt
		}
		seen[id] = true
		t, err := f.node(ctx, id, false)
		if err != nil {
			return err
		}
		for i := 0; i < t.count; i++ {
			left, b, err := t.cell(i)
			if err != nil {
				return err
			}
			if t.interior {
				err = walk(left, depth+1)
			} else {
				cols := 2
				if root == 1 {
					cols = 5
				}
				_, r, e := f.row(ctx, b, cols)
				if e != nil {
					return e
				}
				err = visit(r)
			}
			if err != nil {
				return err
			}
		}
		if t.interior {
			return walk(t.right, depth+1)
		}
		return nil
	}
	return walk(root, 0)
}
