package storage

import (
	"fmt"
	"math/bits"
	"sort"
)

// Each word counts the occupied slots before it. This lets a coordinate
// address a compact row ID array without reserving space for missing cells.
type gridBitmap []struct {
	mask   uint64
	before int
}

func (p *packedIntegerIndex) buildBitmapGrid(rows [][]any, positions []int, name string, size int) (*packedIntegerIndex, error) {
	words := make(gridBitmap, 1+(size-1)/64)
	// Permuting in place would need a visited set, so recompute positions
	// from the immutable rows after the prefix counts are available.
	for _, row := range rows {
		slot := p.gridPosition(row, positions)
		word := &words[slot/64]
		bit := uint64(1) << (slot % 64)
		if word.mask&bit != 0 {
			return nil, fmt.Errorf("unique index %q: duplicate key", name)
		}
		word.mask |= bit
	}
	count := 0
	for i := range words {
		words[i].before = count
		count += bits.OnesCount64(words[i].mask)
	}
	p.occupied = words
	for id, row := range rows {
		pos, _ := p.gridRank(p.gridPosition(row, positions), true)
		p.ids[pos] = id
	}
	return p, nil
}

// gridRank returns the insertion point in key order. A prefix, an absent
// cell and the upper bound just past the last slot are never exact hits.
func (p *packedIntegerIndex) gridRank(slot int, exact bool) (int, bool) {
	if p.occupied == nil {
		return slot, exact
	}
	if slot/64 == len(p.occupied) {
		return len(p.ids), false
	}
	word := p.occupied[slot/64]
	bit := uint64(1) << (slot % 64)
	return word.before + bits.OnesCount64(word.mask&(bit-1)), exact && word.mask&bit != 0
}

// slot inverts gridRank for a materialized key. Empty words can share
// the same prefix count, so select the last word starting at or before pos.
func (words gridBitmap) slot(pos int) int {
	i := sort.Search(len(words), func(i int) bool { return words[i].before > pos }) - 1
	word := words[i]
	n := pos - word.before
	if word.mask == ^uint64(0) {
		return i*64 + n
	}
	for range n {
		word.mask &= word.mask - 1
	}
	return i*64 + bits.TrailingZeros64(word.mask)
}

// orderedSlots walks the set bits directly so persistence and the first
// mutation expand all keys in linear time without a binary search per key.
func (p *packedIntegerIndex) orderedSlots(yield func(pos, slot int) bool) {
	if p.occupied == nil {
		for i := range p.ids {
			if !yield(i, i) {
				return
			}
		}
		return
	}
	for i, w := range p.occupied {
		pos := w.before
		for mask := w.mask; mask != 0; mask &= mask - 1 {
			if !yield(pos, 64*i+bits.TrailingZeros64(mask)) {
				return
			}
			pos++
		}
	}
}
