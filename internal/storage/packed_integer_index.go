package storage

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sort"
)

// Snapshots share immutable, pointer-free arrays. Row IDs are in key
// order. A complete grid needs no separate keys, sparse keys stay in
// table order so the sort only moves row IDs.
type packedIntegerIndex struct {
	keys     []byte
	ids      []int
	width    int
	dense    bool
	occupied gridBitmap
	fields   []integerField
	codes    interface{ at(int) uint64 }
}

// Bias signed values into canonical unsigned order before subtraction.
// Constant columns cost zero bits, including a common zoom level.
type integerField struct {
	base, high, mask uint64
	stride           int
	shift            int
}

type integerCode interface {
	uint8 | uint16 | uint32 | uint64
}

type integerCodes[T integerCode] []T

func (c integerCodes[T]) at(i int) uint64 { return uint64(c[i]) }

func (p *packedIntegerIndex) isGrid() bool {
	return p != nil && (p.dense || p.occupied != nil)
}

func (p *packedIntegerIndex) entryKeyInto(dst []byte, pos int) []byte {
	if p.occupied != nil {
		pos = p.occupied.slot(pos)
	}
	return p.slotKeyInto(dst, pos)
}

// Each field advances by one after all combinations of columns to its
// right have been exhausted. Missing cells still occupy a grid slot.
func (p *packedIntegerIndex) slotKeyInto(dst []byte, pos int) []byte {
	if !p.isGrid() {
		return p.keyInto(dst, p.ids[pos])
	}
	for _, f := range p.fields {
		dst = appendIndexNumber(dst, canonicalIndexIntTag, f.base+uint64(pos/f.stride))
		pos %= f.stride
	}
	return dst[:len(dst):len(dst)]
}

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
	if p := idx.packed; p != nil && p.keys == nil {
		return make([]byte, 0, p.width)
	}
	return nil
}

// The returned key borrows scratch until the next iteration.
func (idx *SecondaryIndex) coldEntry(i int, scratch []byte) IndexEntry {
	if p := idx.packed; p != nil {
		return IndexEntry{Key: p.entryKeyInto(scratch, i), RowIDs: p.ids[i : i+1 : i+1]}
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
	for i, slot := range p.orderedSlots {
		list.appendBuildNode(&last, newSinglePostingNode(p.slotKeyInto(buf[:0], slot), p.ids[i], randomSkipListLevel()), 1)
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
	for i, slot := range p.orderedSlots {
		key := p.slotKeyInto(keys[:0:p.width], slot)
		if p.keys != nil {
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
			f.high = max(f.high, v)
		}
	}
	// The most significant field is the first SQL index column.
	total := 0
	for i := len(fields) - 1; i >= 0; i-- {
		f := &fields[i]
		n := bits.Len64(f.high - f.base)
		f.shift = total
		f.mask = (uint64(1) << n) - 1
		total += n
	}
	width := len(positions) * numericComponentLen
	p := &packedIntegerIndex{width: width, fields: fields, ids: make([]int, len(t.Rows))}
	// A bitmap plus one rank per word uses roughly one byte per row
	// at 25% occupancy. Retain the offset representation for wider gaps.
	if size := p.gridSize(); size == len(t.Rows) {
		return p.buildGrid(t.Rows, positions, idx.Name)
	} else if size > len(t.Rows) {
		return p.buildBitmapGrid(t.Rows, positions, idx.Name, size)
	}
	switch {
	case total <= 8:
		return buildIntegerCodes[uint8](p, t.Rows, positions, idx.Name)
	case total <= 16:
		return buildIntegerCodes[uint16](p, t.Rows, positions, idx.Name)
	case total <= 32:
		return buildIntegerCodes[uint32](p, t.Rows, positions, idx.Name)
	case total <= 64:
		return buildIntegerCodes[uint64](p, t.Rows, positions, idx.Name)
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
		if p.isGrid() {
			return p.searchGrid(key)
		}
		return slices.BinarySearchFunc(p.ids, key, p.compareKey)
	}
	return slices.BinarySearchFunc(idx.Entries, key, func(e IndexEntry, target []byte) int { return bytes.Compare(e.Key, target) })
}

// TinyGo 0.45 panics compiling the interface assignment in a generic method.
func buildIntegerCodes[T integerCode](p *packedIntegerIndex, rows [][]any, positions []int, name string) (*packedIntegerIndex, error) {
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

// Check the Cartesian product before allocating anything based on the
// coordinate ranges. Even a single column may span the full int64 domain.
func (p *packedIntegerIndex) gridSize() int {
	limit := min(len(p.ids), math.MaxInt/4) * 4
	size := 1
	for i := len(p.fields) - 1; i >= 0; i-- {
		f := &p.fields[i]
		delta := f.high - f.base
		if delta >= uint64(limit/size) {
			return 0
		}
		f.stride = size
		size *= int(delta) + 1
	}
	return size
}

func (p *packedIntegerIndex) gridPosition(row []any, positions []int) int {
	pos := 0
	for i, col := range positions {
		f := p.fields[i]
		_, v := numericIndexValue(row[col])
		pos += int(v-f.base) * f.stride
	}
	return pos
}

func (p *packedIntegerIndex) buildGrid(rows [][]any, positions []int, name string) (*packedIntegerIndex, error) {
	for id, row := range rows {
		pos := p.gridPosition(row, positions)
		if p.ids[pos] != 0 {
			return nil, fmt.Errorf("unique index %q: duplicate key", name)
		}
		// One-based IDs leave zero available for collision detection.
		p.ids[pos] = id + 1
	}
	// No holes remain because there are as many distinct keys as slots.
	for i := range p.ids {
		p.ids[i]--
	}
	p.dense = true
	return p, nil
}

func (p *packedIntegerIndex) searchGrid(key []byte) (int, bool) {
	pos := 0
	rest := key
	for _, f := range p.fields {
		if len(rest) == 0 {
			return p.gridRank(pos, false)
		}
		if len(rest) == 1 && rest[0] == 0xff {
			// Inclusive upper endpoint followed by any suffix.
			return p.gridRank(pos+(int(f.high-f.base)+1)*f.stride, false)
		}
		if !validNumericKey(rest) || rest[0] != canonicalIndexIntTag {
			// Preserve canonical byte ordering for other SQL types and
			// synthetic range bounds that end inside a component.
			return sort.Find(len(p.ids), func(i int) int {
				var buf [128]byte
				return bytes.Compare(key, p.entryKeyInto(buf[:0], i))
			})
		}
		v := binary.BigEndian.Uint64(rest[5:numericComponentLen])
		if v < f.base {
			return p.gridRank(pos, false)
		}
		if v > f.high {
			return p.gridRank(pos+(int(f.high-f.base)+1)*f.stride, false)
		}
		pos += int(v-f.base) * f.stride
		rest = rest[numericComponentLen:]
	}
	if len(rest) > 0 {
		return p.gridRank(pos+1, false)
	}
	return p.gridRank(pos, true)
}
