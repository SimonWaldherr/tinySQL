package storage

import (
	"bytes"
	"context"
	"slices"
)

// IntegerIndexRange covers an exact equality prefix and the next integer
// component. Additional components retain index order within each integer.
// The engine verifies that this order matches the requested SQL order.
type IntegerIndexRange struct {
	Index    *SecondaryIndex
	Prefix   []any
	Min, Max int64
}

// Visit walks the non-NULL keys in [Min, Max]. Posting slices are borrowed
// under the DB content lock. Keep table order within a key in either direction.
func (r IntegerIndexRange) Visit(ctx context.Context, desc bool, fn func(ids []int, sorted bool) bool) error {
	return r.visit(ctx, desc, nil, fn)
}

func (r IntegerIndexRange) visit(ctx context.Context, desc bool, offset *int, fn func(ids []int, sorted bool) bool) error {
	if r.Index == nil || len(r.Prefix) >= len(r.Index.Columns) {
		return ErrIndexRangeUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil || r.Min > r.Max {
		return err
	}
	// Both endpoints of an immutable grid are insertion ranks. Skip
	// directly to the requested page without reconstructing any keys.
	r.Index.mu.RLock()
	p := r.Index.packed
	r.Index.mu.RUnlock()
	if p.isGrid() {
		return r.visitGrid(ctx, p, desc, offset, fn)
	}
	var loBuf, hiBuf [128]byte
	lo, hi := r.bounds(loBuf[:0], hiBuf[:0])
	keys := 0
	var err error
	visit := func(key []byte, ids []int, sorted bool) bool {
		if desc && bytes.Compare(key, lo) < 0 || !desc && bytes.Compare(key, hi) >= 0 {
			return false
		}
		keys++
		if keys&255 == 0 {
			if err = ctx.Err(); err != nil {
				return false
			}
		}
		return len(ids) == 0 || fn(ids, sorted)
	}
	if desc {
		r.Index.visitBefore(hi, visit)
	} else {
		r.Index.visitRange(lo, visit)
	}
	return err
}

func (r IntegerIndexRange) bounds(loBuf, hiBuf []byte) ([]byte, []byte) {
	prefix := canonicalIndexKeyInto(loBuf, r.Prefix)
	lo := AppendCanonicalIndexInt(prefix, r.Min)
	// All canonical component tags sort before 0xff. Include every suffix
	// of the upper endpoint without incrementing a possible MaxInt64.
	hi := AppendCanonicalIndexInt(append(hiBuf, prefix...), r.Max)
	hi = append(hi, 0xff)
	return lo, hi
}

// Keep the endpoint buffers local to the immutable index path. The
// general index visitor can cause its key arguments to escape.
func (r IntegerIndexRange) visitGrid(ctx context.Context, p *packedIntegerIndex, desc bool, offset *int, fn func([]int, bool) bool) error {
	var loBuf, hiBuf [128]byte
	lo, hi := r.bounds(loBuf[:0], hiBuf[:0])
	first, _ := p.searchGrid(lo)
	end, _ := p.searchGrid(hi)
	if offset != nil {
		if *offset >= end-first {
			return nil
		}
		if desc {
			end -= *offset
		} else {
			first += *offset
		}
		*offset = 0
	}
	for n := 0; first < end; n++ {
		if n&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		i := first
		if desc {
			end--
			i = end
		} else {
			first++
		}
		if !fn(p.ids[i:i+1:i+1], true) {
			break
		}
	}
	return nil
}

func (idx *SecondaryIndex) visitBefore(end []byte, visit func([]byte, []int, bool) bool) {
	idx.mu.RLock()
	if fast := idx.fast; fast != nil {
		idx.mu.RUnlock()
		fast.rangeBefore(end, func(key []byte, ids []int) bool { return visit(key, ids, true) })
		return
	}
	defer idx.mu.RUnlock()
	pos, _ := idx.coldSearch(end)
	scratch := idx.coldKeyBuffer()
	for i := pos - 1; i >= 0; i-- {
		e := idx.coldEntry(i, scratch)
		if !visit(e.Key, e.RowIDs, false) {
			break
		}
	}
}

// Page skips whole postings before copying row IDs. Only a partially
// skipped, unsorted legacy posting may need a temporary sorted prefix.
func (r IntegerIndexRange) Page(ctx context.Context, desc bool, offset, limit int) ([]int, error) {
	return r.PageInto(ctx, desc, offset, limit, nil)
}

// PageInto reuses caller-owned row ID storage for a single page.
func (r IntegerIndexRange) PageInto(ctx context.Context, desc bool, offset, limit int, dst []int) ([]int, error) {
	if offset < 0 || limit <= 0 {
		return nil, ErrIndexRangeUnsupported
	}
	out := dst[:0]
	if out == nil {
		out = make([]int, 0, min(limit, 64))
	}
	err := r.visit(ctx, desc, &offset, func(ids []int, sorted bool) bool {
		if offset >= len(ids) {
			offset -= len(ids)
			return true
		}
		n := min(len(ids)-offset, limit-len(out))
		if sorted || len(ids) == 1 || slices.IsSorted(ids) {
			out = append(out, ids[offset:offset+n]...)
		} else if offset == 0 {
			out = appendSmallestRowIDs(out, ids, n)
		} else {
			first := appendSmallestRowIDs(nil, ids, offset+n)
			out = append(out, first[offset:]...)
		}
		offset = 0
		return len(out) < limit
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
