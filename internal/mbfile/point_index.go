package mbfile

import "sync/atomic"

// A large normalized archive has two frequently visited trees. Keep their
// interior pages and the map leaves away from the much larger image payloads.
// Each set has a fixed number of slots. Reads do not update shared counters.
const ways = 16

type indexSet struct {
	slots [ways]atomic.Pointer[indexEntry]
	next  atomic.Uint32
}

type indexEntry struct {
	id   uint32
	tree node
}

type pointIndex []indexSet

func makePointIndex(pages uint32, size int) pointIndex {
	// At most one extra page per 256 archive pages, capped at 24 MiB.
	// Small archives already fit many hot nodes in the general cache.
	slots := min(int(pages/256), (24<<20)/size)
	if slots < 64 {
		return nil
	}
	return make(pointIndex, slots/ways)
}

func (c pointIndex) set(id uint32) *indexSet {
	// Use high bits of the multiplicative hash to spread evenly spaced IDs.
	return &c[uint64(id*0x9e3779b9)*uint64(len(c))>>32]
}

func (s *indexSet) lookup(id uint32) *indexEntry {
	for i := range s.slots {
		e := s.slots[i].Load()
		if e == nil || e.id == id {
			return e
		}
	}
	return nil
}

func (s *indexSet) store(id uint32, n node) {
	entry := &indexEntry{id: id, tree: n}
	for i := range s.slots {
		slot := &s.slots[i]
		e := slot.Load()
		if e == nil {
			if slot.CompareAndSwap(nil, entry) {
				return
			}
			e = slot.Load()
		}
		if e.id == id {
			return
		}
	}
	s.slots[(s.next.Add(1)-1)%ways].Store(entry)
}
