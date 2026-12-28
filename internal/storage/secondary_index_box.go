package storage

import (
	"bytes"
	"cmp"
	"slices"
	"sort"
)

// Observe every newly linked key. Removing keys preserves a uniform encoding.
// After a mixed key the ordinary walk stays in use until a rebuild or clear.
func (s *SkipList) observePairKey(key []byte) {
	if s.length != 0 && s.pairTags[0] == 0 {
		return
	}
	if len(key) != 2*numericComponentLen || !validNumericKey(key) || !validNumericKey(key[numericComponentLen:]) {
		s.pairTags = [2]byte{}
		return
	}
	tags := [2]byte{key[0], key[numericComponentLen]}
	if s.length == 0 {
		s.pairTags = tags
	} else if s.pairTags != tags {
		s.pairTags = [2]byte{}
	}
}

// Convert the first coordinate to a closed interval, as for the second.
// Only a verified pair of numeric tags makes both payloads comparable.
func (s *SkipList) lookupNumericBox(seek []byte, lo, hi IndexRangeBound, upper uint64, second *nextComponentFilter) []int {
	var lower uint64
	if !lo.Absent {
		lower = numericKeyPayload(seek)
		if !lo.Inclusive {
			if lower == ^uint64(0) {
				return []int{}
			}
			lower++
		}
	}
	if hi.Absent {
		upper = ^uint64(0)
	} else if !hi.Inclusive {
		if upper == 0 {
			return []int{}
		}
		upper--
	}
	if lower > upper || second.lo > second.hi {
		return []int{}
	}
	if len(s.bands) != 0 {
		return s.bandRange(lower, upper, second)
	}

	// Smaller lists can skip excluded runs within each first coordinate.
	out := make([]int, 0, 16)
	for node := s.seekGE(seek); node != nil; {
		x := numericKeyPayload(node.key)
		if x > upper {
			break
		}
		y := numericKeyPayload(node.key[numericComponentLen:])
		switch {
		case x < lower || y > second.hi:
			node = node.skipPairThrough(x, ^uint64(0))
		case y < second.lo:
			node = node.skipPairThrough(x, second.lo-1)
		default:
			out = append(out, node.rowIDs...)
			node = node.forward[0]
		}
	}
	slices.Sort(out)
	return out
}

// Advance only to nodes still inside the excluded interval. A jump cannot
// cross a match because both endpoints have the same first coordinate.
func (node *skipListNode) skipPairThrough(x, y uint64) *skipListNode {
	for {
		next := node.forward[0]
		if next == nil || numericKeyPayload(next.key) != x || numericKeyPayload(next.key[numericComponentLen:]) > y {
			return next
		}
		for level := len(node.forward) - 1; level > 0; level-- {
			jump := node.forward[level]
			if jump != nil && numericKeyPayload(jump.key) == x && numericKeyPayload(jump.key[numericComponentLen:]) <= y {
				next = jump
				break
			}
		}
		node = next
	}
}

const numericBandSize = 1024

// Bands partition the list in (x,y) order. The inclusive upper fence
// includes y because a run of equal x values can span multiple bands.
// Deleting an endpoint can leave a conservative fence in the gap.
type numericBand struct {
	lo    uint64
	upper []byte
	nodes []*skipListNode
	// Parallel sorted coordinates avoid chasing a skip-list node and its
	// key for every binary search probe. Row IDs stay on the mutable node.
	y []uint64
}

func compareBandNodes(a, b *skipListNode) int {
	if c := cmp.Compare(numericKeyPayload(a.key[numericComponentLen:]), numericKeyPayload(b.key[numericComponentLen:])); c != 0 {
		return c
	}
	return cmp.Compare(numericKeyPayload(a.key), numericKeyPayload(b.key))
}

// Take ownership of one run in key order and index it by (y,x).
func newNumericBand(nodes []*skipListNode) numericBand {
	b := numericBand{lo: numericKeyPayload(nodes[0].key), upper: nodes[len(nodes)-1].key, nodes: nodes}
	slices.SortFunc(nodes, compareBandNodes)
	b.y = make([]uint64, len(nodes), cap(nodes))
	for i, n := range nodes {
		b.y[i] = numericKeyPayload(n.key[numericComponentLen:])
	}
	return b
}

func (s *SkipList) buildNumericBands() {
	s.bands = nil
	if s.pairTags[0] == 0 || s.length < 4*numericBandSize {
		return
	}
	n := s.head.forward[0]
	s.bands = make([]numericBand, 0, (s.length+numericBandSize-1)/numericBandSize)
	for left := s.length; left > 0; left -= numericBandSize {
		// Independent backing arrays let a growing band release its old nodes.
		count := min(numericBandSize, left)
		nodes := make([]*skipListNode, count, count+8)
		for i := range nodes {
			nodes[i] = n
			n = n.forward[0]
		}
		s.bands = append(s.bands, newNumericBand(nodes))
	}
}

func (s *SkipList) bandForKey(key []byte) int {
	return sort.Search(len(s.bands), func(i int) bool {
		return bytes.Compare(s.bands[i].upper, key) >= 0
	})
}

func (s *SkipList) insertBandNode(node *skipListNode) {
	if s.pairTags[0] == 0 {
		s.bands = nil
		return
	}
	i := s.bandForKey(node.key)
	if i == len(s.bands) {
		i--
		s.bands[i].upper = node.key
	}
	b := &s.bands[i]
	b.lo = min(b.lo, numericKeyPayload(node.key))
	j, _ := slices.BinarySearchFunc(b.nodes, node, compareBandNodes)
	b.nodes = slices.Insert(b.nodes, j, node)
	b.y = slices.Insert(b.y, j, numericKeyPayload(node.key[numericComponentLen:]))
	if len(b.nodes) == 2*numericBandSize {
		// Split in primary order so that no key can belong to both halves.
		slices.SortFunc(b.nodes, func(a, b *skipListNode) int { return bytes.Compare(a.key, b.key) })
		right := newNumericBand(slices.Clone(b.nodes[numericBandSize:]))
		*b = newNumericBand(slices.Delete(b.nodes, numericBandSize, len(b.nodes)))
		s.bands = slices.Insert(s.bands, i+1, right)
	}
}

func (s *SkipList) removeBandNode(node *skipListNode) {
	i := s.bandForKey(node.key)
	b := &s.bands[i]
	j, _ := slices.BinarySearchFunc(b.nodes, node, compareBandNodes)
	b.nodes = slices.Delete(b.nodes, j, j+1)
	b.y = slices.Delete(b.y, j, j+1)
	if len(b.nodes) == 0 {
		s.bands = slices.Delete(s.bands, i, i+1)
	}
}

func (s *SkipList) bandRange(lower, upper uint64, second *nextComponentFilter) []int {
	out := make([]int, 0, 64)
	start := sort.Search(len(s.bands), func(i int) bool { return numericKeyPayload(s.bands[i].upper) >= lower })
	for i := start; i < len(s.bands); i++ {
		b := &s.bands[i]
		if b.lo > upper {
			break
		}
		covered := lower <= b.lo && numericKeyPayload(b.upper) <= upper
		j, _ := slices.BinarySearch(b.y, second.lo)
		for ; j < len(b.y) && b.y[j] <= second.hi; j++ {
			node := b.nodes[j]
			if !covered {
				x := numericKeyPayload(node.key)
				if x < lower || x > upper {
					continue
				}
			}
			out = append(out, node.rowIDs...)
		}
	}
	slices.Sort(out)
	return out
}
