package pager

import (
	"encoding/binary"
	"sync"
	"unsafe"
)

// Immutable table trees often split every N rows. Retain the exact
// separators and child addresses of these branches without keeping whole
// pages hot. A change in spacing or too many extents uses the normal pager.
type rowBranch struct {
	first, step uint64
	id, right   PageID
	slots, runs int32
	spans       [8]childSpan
}

type childSpan struct {
	slot  int32
	child PageID
}

func (b *rowBranch) build(bp *BTreePage) bool {
	slots := bp.slotCount()
	if slots < 2 || slots > (len(bp.buf)-btreeSlotDirOff)/slotEntrySize {
		return false
	}
	b.slots = int32(slots)
	b.right = bp.RightChild()
	var previous uint64
	var prevChild PageID
	for i := 0; i < slots; i++ {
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
			if int(b.runs) == len(b.spans) {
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

// Each bucket holds four branches. Allocate it only on a branch miss,
// keeping idle readers and short scans well below the configured ceiling.
type routeBucket [4]rowBranch

const (
	bucketBytes  = int64(unsafe.Sizeof(routeBucket{}))
	pointerBytes = int64(unsafe.Sizeof((*routeBucket)(nil)))
)

type rowRoutes struct {
	mu        sync.RWMutex
	buckets   []*routeBucket // fixed length from open to close
	allocated int64
}

func (r *rowRoutes) configure(budget int64) {
	count := min(budget/(bucketBytes+pointerBytes), 4096)
	if count > 0 {
		r.buckets = make([]*routeBucket, count)
	}
}

func (r *rowRoutes) bytes() int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return int64(len(r.buckets))*pointerBytes + r.allocated*bucketBytes
}

func (r *rowRoutes) bucket(id PageID) int {
	// Branch pages recur at nearly fixed strides in packed imports.
	// Mix both halves before scaling to avoid concentrating such a stride
	// in just a few buckets.
	h := uint32(id) * 0x9e3779b1
	h = (h ^ (h >> 16)) * 0x85ebca6b
	return int(uint64(h^(h>>13)) * uint64(len(r.buckets)) >> 32)
}

func (r *rowRoutes) lookup(id PageID, key uint64) (PageID, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	bucket := r.buckets[r.bucket(id)]
	if bucket == nil {
		return InvalidPageID, false
	}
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
	index := r.bucket(id)
	bucket := r.buckets[index]
	if bucket == nil {
		bucket = new(routeBucket)
		r.buckets[index] = bucket
		r.allocated++
	}
	for i := range bucket {
		if bucket[i].id == id || bucket[i].id == InvalidPageID {
			bucket[i] = b
			return
		}
	}
	bucket[0] = b
}
