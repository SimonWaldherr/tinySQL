package storage

import (
	"bytes"
	"cmp"
	"fmt"
	"math"
	"math/bits"
	"slices"
)

// Immutable arrays can be shared by snapshots. Keys stay in table order,
// only row positions are sorted. Neither backing array contains pointers.
type packedIntegerIndex struct {
	keys   []byte
	ids    []int
	width  int
	fields []integerField
	codes  interface{ at(int) uint64 }
}

// Bias signed values into canonical unsigned order before subtraction.
// Constant columns cost zero bits, including a common zoom level.
type integerField struct {
	base, mask uint64
	shift      int
}

type integerCode interface {
	uint8 | uint16 | uint32 | uint64
}

type integerCodes[T integerCode] []T

func (c integerCodes[T]) at(i int) uint64 { return uint64(c[i]) }

func (p *packedIntegerIndex) keyInto(dst []byte, id int) []byte {
	if p.codes != nil {
		code := p.codes.at(id)
		for _, f := range p.fields {
			dst = appendIndexNumber(dst, canonicalIndexIntTag, f.base+((code>>f.shift)&f.mask))
		}
		return dst[:len(dst):len(dst)]
	}
	start := id * p.width
	end := start + p.width
	return p.keys[start:end:end]
}

func (p *packedIntegerIndex) compareKey(id int, target []byte) int {
	var buf [128]byte
	return bytes.Compare(p.keyInto(buf[:0], id), target)
}

func (idx *SecondaryIndex) coldLen() int {
	if idx.packed != nil {
		return len(idx.packed.ids)
	}
	return len(idx.Entries)
}

func (idx *SecondaryIndex) coldKeyBuffer() []byte {
	if p := idx.packed; p != nil && p.codes != nil {
		return make([]byte, 0, p.width)
	}
	return nil
}

// The returned key borrows scratch until the next iteration.
func (idx *SecondaryIndex) coldEntry(i int, scratch []byte) IndexEntry {
	if p := idx.packed; p != nil {
		return IndexEntry{Key: p.keyInto(scratch, p.ids[i]), RowIDs: p.ids[i : i+1 : i+1]}
	}
	return idx.Entries[i]
}

// Hydrate without first allocating a temporary IndexEntry per key.
func (idx *SecondaryIndex) mutableCopy() *SkipList {
	p := idx.packed
	if p == nil {
		return newSkipListFromEntries(idx.Entries)
	}
	list := NewSkipList()
	var last [skipListMaxLevel]*skipListNode
	for i := range last {
		last[i] = list.head
	}
	var buf [128]byte
	for _, id := range p.ids {
		list.appendBuildNode(&last, newSinglePostingNode(p.keyInto(buf[:0], id), id, randomSkipListLevel()), 1)
	}
	return list
}

// Detach all exported slices from the immutable snapshot.
func (idx *SecondaryIndex) copyColdEntries() []IndexEntry {
	if idx.packed == nil {
		return cloneIndexEntries(idx.Entries)
	}
	p := idx.packed
	out := make([]IndexEntry, len(p.ids))
	ids := slices.Clone(p.ids)
	keys := make([]byte, len(ids)*p.width)
	for i, id := range ids {
		key := p.keyInto(keys[:0:p.width], id)
		if p.codes == nil {
			copy(keys, key)
		}
		out[i] = IndexEntry{Key: keys[:p.width:p.width], RowIDs: ids[i : i+1 : i+1]}
		keys = keys[p.width:]
	}
	return out
}

func (t *Table) buildIntegerEntries(idx *SecondaryIndex, positions []int) (*packedIntegerIndex, error) {
	if len(t.Rows) == 0 || len(positions) > math.MaxInt/numericComponentLen/len(t.Rows) {
		return nil, nil
	}
	fields := make([]integerField, len(positions))
	for i := range fields {
		fields[i].base = math.MaxUint64
	}
	for _, row := range t.Rows {
		if len(row) < len(positions) {
			return nil, nil
		}
		for j, pos := range positions {
			if pos >= len(row) {
				return nil, nil
			}
			tag, v := numericIndexValue(row[pos])
			if tag != canonicalIndexIntTag {
				return nil, nil
			}
			f := &fields[j]
			f.base = min(f.base, v)
			f.mask = max(f.mask, v)
		}
	}
	// The most significant field is the first SQL index column.
	total := 0
	for i := len(fields) - 1; i >= 0; i-- {
		f := &fields[i]
		n := bits.Len64(f.mask - f.base)
		f.shift = total
		f.mask = (uint64(1) << n) - 1
		total += n
	}
	width := len(positions) * numericComponentLen
	p := &packedIntegerIndex{width: width, fields: fields, ids: make([]int, len(t.Rows))}
	switch {
	case total <= 8:
		return buildCodes[uint8](p, t.Rows, positions, idx.Name)
	case total <= 16:
		return buildCodes[uint16](p, t.Rows, positions, idx.Name)
	case total <= 32:
		return buildCodes[uint32](p, t.Rows, positions, idx.Name)
	case total <= 64:
		return buildCodes[uint64](p, t.Rows, positions, idx.Name)
	}
	p.fields = nil
	p.keys = make([]byte, 0, len(t.Rows)*width)
	for i, row := range t.Rows {
		p.ids[i] = i
		for _, pos := range positions {
			p.keys = appendCanonicalIndexValue(p.keys, row[pos])
		}
	}
	slices.SortFunc(p.ids, func(a, b int) int { return bytes.Compare(p.keyInto(nil, a), p.keyInto(nil, b)) })
	for i := 1; i < len(p.ids); i++ {
		if bytes.Equal(p.keyInto(nil, p.ids[i-1]), p.keyInto(nil, p.ids[i])) {
			return nil, fmt.Errorf("unique index %q: duplicate key", idx.Name)
		}
	}
	return p, nil
}

// coldSearch returns the first entry at or above key in either sorted
// representation. The caller holds idx.mu for the duration of the search.
func (idx *SecondaryIndex) coldSearch(key []byte) (int, bool) {
	if p := idx.packed; p != nil {
		return slices.BinarySearchFunc(p.ids, key, p.compareKey)
	}
	return slices.BinarySearchFunc(idx.Entries, key, func(e IndexEntry, target []byte) int { return bytes.Compare(e.Key, target) })
}

func buildCodes[T integerCode](p *packedIntegerIndex, rows [][]any, positions []int, name string) (*packedIntegerIndex, error) {
	codes := make(integerCodes[T], len(rows))
	for i, row := range rows {
		var code uint64
		for j, pos := range positions {
			f := p.fields[j]
			_, v := numericIndexValue(row[pos])
			code |= (v - f.base) << f.shift
		}
		codes[i] = T(code)
		p.ids[i] = i
	}
	slices.SortFunc(p.ids, func(a, b int) int { return cmp.Compare(codes[a], codes[b]) })
	for i := 1; i < len(p.ids); i++ {
		if codes[p.ids[i-1]] == codes[p.ids[i]] {
			return nil, fmt.Errorf("unique index %q: duplicate key", name)
		}
	}
	p.codes = codes
	return p, nil
}
