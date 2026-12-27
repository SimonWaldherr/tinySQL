package storage

import (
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

	// After a key change the towers still skip excluded runs within
	// each first coordinate, without rebuilding a directory on writes.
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

// A band covers a consecutive run of first coordinates. Its node references
// are sorted on the second axis, with no copy of keys or postings.
type numericBand struct {
	lo, hi uint64
	nodes  []*skipListNode
}

func (s *SkipList) buildNumericBands() {
	const size = 1024
	if s.pairTags[0] == 0 || s.length < 4*size {
		return
	}
	nodes := make([]*skipListNode, s.length)
	n := s.head.forward[0]
	s.bands = make([]numericBand, 0, (s.length+size-1)/size)
	for len(nodes) > 0 {
		count := min(size, len(nodes))
		b := numericBand{lo: numericKeyPayload(n.key), nodes: nodes[:count:count]}
		for i := range b.nodes {
			b.nodes[i] = n
			n = n.forward[0]
		}
		b.hi = numericKeyPayload(b.nodes[count-1].key)
		slices.SortFunc(b.nodes, func(a, b *skipListNode) int {
			return cmp.Compare(numericKeyPayload(a.key[numericComponentLen:]), numericKeyPayload(b.key[numericComponentLen:]))
		})
		s.bands = append(s.bands, b)
		nodes = nodes[count:]
	}
}

func (s *SkipList) bandRange(lower, upper uint64, second *nextComponentFilter) []int {
	out := make([]int, 0, 16)
	start := sort.Search(len(s.bands), func(i int) bool { return s.bands[i].hi >= lower })
	for _, b := range s.bands[start:] {
		if b.lo > upper {
			break
		}
		j := sort.Search(len(b.nodes), func(j int) bool {
			return numericKeyPayload(b.nodes[j].key[numericComponentLen:]) >= second.lo
		})
		for _, node := range b.nodes[j:] {
			if numericKeyPayload(node.key[numericComponentLen:]) > second.hi {
				break
			}
			x := numericKeyPayload(node.key)
			if x < lower || x > upper {
				continue
			}
			out = append(out, node.rowIDs...)
		}
	}
	slices.Sort(out)
	return out
}
