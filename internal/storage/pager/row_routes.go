package pager

import (
	"encoding/binary"
	"sync"
)

// Immutable table trees often split every N rows. Retain the exact
// separators and child addresses of these branches without keeping whole
// pages hot. A change in spacing or too many extents uses the normal pager.
type rowBranch struct {
	first, step uint64
	id, right   PageID
	slots, runs int
	spans       [8]childSpan
}

type childSpan struct {
	slot  int32
	child PageID
}

func (b *rowBranch) build(bp *BTreePage) bool {
	b.slots = bp.slotCount()
	if b.slots < 2 || b.slots > (len(bp.buf)-btreeSlotDirOff)/slotEntrySize {
		return false
	}
	b.right = bp.RightChild()
	var previous uint64
	var prevChild PageID
	for i := 0; i < b.slots; i++ {
		const length = internalRecordHeaderSize + 8
		slot := bp.getSlotEntry(i)
		if slot.Length != length || int(slot.Offset) > len(bp.buf)-length {
			return false
		}
		record := bp.buf[int(slot.Offset) : int(slot.Offset)+length]
		if binary.LittleEndian.Uint16(record[4:]) != 8 {
			return false
		}
		key := binary.BigEndian.Uint64(record[6:])
		if i == 0 {
			b.first = key
		} else {
			if key <= previous {
				return false
			}
			if i == 1 {
				b.step = key - previous
			} else if key-previous != b.step {
				return false
			}
		}
		child := PageID(binary.LittleEndian.Uint32(record))
		if i == 0 || child != prevChild+1 {
			if b.runs == len(b.spans) {
				return false
			}
			b.spans[b.runs] = childSpan{int32(i), child}
			b.runs++
		}
		prevChild, previous = child, key
	}
	return true
}

func (b *rowBranch) child(key uint64) PageID {
	slot := uint64(0)
	if key >= b.first {
		slot = (key - b.first) / b.step
		if slot >= uint64(b.slots-1) {
			return b.right
		}
		slot++
	}
	for i := b.runs - 1; i >= 0; i-- {
		run := b.spans[i]
		if slot >= uint64(run.slot) {
			return run.child + PageID(slot-uint64(run.slot))
		}
	}
	return InvalidPageID
}

// Four choices per page keep the directory bounded with no per-seek
// allocation. A zero step caches the decision to use an irregular page.
type rowRoutes struct {
	mu      sync.RWMutex
	entries []rowBranch
}

func (r *rowRoutes) bucket(id PageID) []rowBranch {
	start := int(uint32(id) * 2654435761 % uint32(len(r.entries)-3))
	return r.entries[start : start+4]
}

func (r *rowRoutes) lookup(id PageID, key uint64) (PageID, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	bucket := r.bucket(id)
	for i := range bucket {
		b := &bucket[i]
		if b.id == id {
			if b.step == 0 {
				return InvalidPageID, true
			}
			return b.child(key), true
		}
	}
	return InvalidPageID, false
}

func (r *rowRoutes) remember(id PageID, bp *BTreePage) {
	b := rowBranch{id: id}
	if !b.build(bp) {
		b.step = 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	bucket := r.bucket(id)
	for i := range bucket {
		if bucket[i].id == id || bucket[i].id == InvalidPageID {
			bucket[i] = b
			return
		}
	}
	bucket[0] = b
}

// Budget conservatively for each directory entry on all architectures.
const rowRouteEntryBytes = 128
