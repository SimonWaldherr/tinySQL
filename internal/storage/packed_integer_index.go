package storage

import (
	"bytes"
	"fmt"
	"math"
	"slices"
)

// Immutable arrays can be shared by snapshots. Keys stay in table order,
// only row positions are sorted. Neither backing array contains pointers.
type packedIntegerIndex struct {
	keys  []byte
	ids   []int
	width int
}

func (p *packedIntegerIndex) key(id int) []byte {
	start := id * p.width
	end := start + p.width
	return p.keys[start:end:end]
}

func (idx *SecondaryIndex) coldLen() int {
	if idx.packed != nil {
		return len(idx.packed.ids)
	}
	return len(idx.Entries)
}

func (idx *SecondaryIndex) coldEntry(i int) IndexEntry {
	if p := idx.packed; p != nil {
		return IndexEntry{Key: p.key(p.ids[i]), RowIDs: p.ids[i : i+1 : i+1]}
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
	for _, id := range p.ids {
		list.appendBuildNode(&last, newSinglePostingNode(p.key(id), id, randomSkipListLevel()), 1)
	}
	return list
}

// Detach all exported slices from the immutable snapshot.
func (idx *SecondaryIndex) copyColdEntries() []IndexEntry {
	if idx.packed == nil {
		return cloneIndexEntries(idx.Entries)
	}
	out := make([]IndexEntry, idx.coldLen())
	for i := range out {
		out[i] = idx.coldEntry(i)
	}
	copyIndexEntries(out, out)
	return out
}

func (t *Table) buildIntegerEntries(idx *SecondaryIndex, positions []int) (*packedIntegerIndex, error) {
	if len(t.Rows) == 0 || len(positions) > math.MaxInt/numericComponentLen/len(t.Rows) {
		return nil, nil
	}
	for _, row := range t.Rows {
		if len(row) < len(positions) {
			return nil, nil
		}
		for _, pos := range positions {
			if pos >= len(row) {
				return nil, nil
			}
			switch row[pos].(type) {
			case int, int64:
			default:
				return nil, nil
			}
		}
	}
	width := len(positions) * numericComponentLen
	p := &packedIntegerIndex{width: width, keys: make([]byte, 0, len(t.Rows)*width), ids: make([]int, len(t.Rows))}
	for i, row := range t.Rows {
		p.ids[i] = i
		for _, pos := range positions {
			p.keys = appendCanonicalIndexValue(p.keys, row[pos])
		}
	}
	slices.SortFunc(p.ids, func(a, b int) int { return bytes.Compare(p.key(a), p.key(b)) })
	for i := 1; i < len(p.ids); i++ {
		if bytes.Equal(p.key(p.ids[i-1]), p.key(p.ids[i])) {
			return nil, fmt.Errorf("unique index %q: duplicate key", idx.Name)
		}
	}
	return p, nil
}
