package pager

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// ───────────────────────────────────────────────────────────────────────────
// B+Tree on-disk format
// ───────────────────────────────────────────────────────────────────────────
//
// Internal pages store sorted separator keys and child page pointers.
// Leaf pages store sorted key-value pairs with an optional overflow pointer.
// Both types use slotted-page records for variable-length data.
//
// Internal record layout (per slot):
//   [0:4]   ChildPageID  (uint32 LE) — left child for this key
//   [4:6]   KeyLen       (uint16 LE)
//   [6:6+K] Key          (K bytes)
//   The rightmost child pointer is stored in the page trailer (last 4 bytes
//   before FreeSpaceEnd, managed separately).
//
// Leaf record layout (per slot):
//   [0:2]   KeyLen       (uint16 LE)
//   [2:2+K] Key          (K bytes)
//   [K+2:K+4] Flags      (uint16 LE) — bit 0: overflow, bit 1: inline tail
//   If overflow:
//     [K+4:K+8] OverflowPageID (uint32 LE)
//     [K+8:K+12] TotalSize    (uint32 LE) — full value size
//     [K+12:]    Inline tail, when bit 1 is set
//   Else:
//     [K+4:K+6] ValLen   (uint16 LE)
//     [K+6:K+6+V] Value  (V bytes)
//
// Page-level metadata stored right after PageHeader:
//   [32:33]  IsLeaf       (uint8 — 1=leaf, 0=internal)
//   [33:35]  KeyCount     (uint16 LE) — managed by slotted page SlotCount
//   [35:39]  RightChild   (uint32 LE) — only for internal pages
//   [39:43]  NextLeaf     (uint32 LE) — only for leaf pages (sibling pointer)
//   [43:47]  PrevLeaf     (uint32 LE) — only for leaf pages (sibling pointer)
//
// The slotted-page header starts at offset 48 (overriding the standard 32).
// We therefore customise the slotted-page layout for B+Tree pages.

const (
	btreeMetaOff       = PageHeaderSize    // 32
	btreeIsLeafOff     = btreeMetaOff      // 32, 1 byte
	btreeKeyCountOff   = btreeMetaOff + 1  // 33, 2 bytes
	btreeRightChildOff = btreeMetaOff + 3  // 35, 4 bytes (internal)
	btreeNextLeafOff   = btreeMetaOff + 3  // 35, 4 bytes (leaf)
	btreePrevLeafOff   = btreeMetaOff + 7  // 39, 4 bytes (leaf)
	btreeSlotHdrOff    = btreeMetaOff + 11 // 43
	// Overriding slotted page: SlotCount at 43, FreeSpaceEnd at 45,
	// slot directory starts at 47.
	btreeSlotDirOff = btreeSlotHdrOff + 4 // 47
)

// Leaf record flags.
const (
	leafFlagOverflow     uint16 = 1 << 0
	leafFlagOverflowTail uint16 = 1 << 1
)

// BTreePage wraps a page buffer as a B+Tree node.
type BTreePage struct {
	buf      []byte
	pageSize int
}

// WrapBTreePage wraps an existing buffer.
func WrapBTreePage(buf []byte) *BTreePage {
	return &BTreePage{buf: buf, pageSize: len(buf)}
}

// InitBTreePage initialises a page as a B+Tree node.
func InitBTreePage(buf []byte, id PageID, leaf bool) *BTreePage {
	pt := PageTypeBTreeInternal
	if leaf {
		pt = PageTypeBTreeLeaf
	}
	h := &PageHeader{Type: pt, ID: id}
	MarshalHeader(h, buf)
	if leaf {
		buf[btreeIsLeafOff] = 1
	} else {
		buf[btreeIsLeafOff] = 0
	}
	binary.LittleEndian.PutUint16(buf[btreeKeyCountOff:], 0)
	binary.LittleEndian.PutUint32(buf[btreeRightChildOff:], uint32(InvalidPageID))
	binary.LittleEndian.PutUint32(buf[btreePrevLeafOff:], uint32(InvalidPageID))
	// Slotted page header: SlotCount=0, FreeSpaceEnd=pageSize
	binary.LittleEndian.PutUint16(buf[btreeSlotHdrOff:], 0)
	binary.LittleEndian.PutUint16(buf[btreeSlotHdrOff+2:], uint16(len(buf)))
	return &BTreePage{buf: buf, pageSize: len(buf)}
}

// ── Accessors ──────────────────────────────────────────────────────────────

// IsLeaf reports whether bp is a leaf node.
func (bp *BTreePage) IsLeaf() bool {
	return bp.buf[btreeIsLeafOff] == 1
}

// KeyCount returns the number of keys stored in bp.
func (bp *BTreePage) KeyCount() int {
	return int(binary.LittleEndian.Uint16(bp.buf[btreeKeyCountOff:]))
}

func (bp *BTreePage) setKeyCount(n int) {
	binary.LittleEndian.PutUint16(bp.buf[btreeKeyCountOff:], uint16(n))
}

// PageID returns bp's persistent page identifier.
func (bp *BTreePage) PageID() PageID {
	return PageID(binary.LittleEndian.Uint32(bp.buf[4:8]))
}

// RightChild returns the rightmost child page of an internal node.
func (bp *BTreePage) RightChild() PageID {
	return PageID(binary.LittleEndian.Uint32(bp.buf[btreeRightChildOff:]))
}

// SetRightChild updates the rightmost child page of an internal node.
func (bp *BTreePage) SetRightChild(pid PageID) {
	binary.LittleEndian.PutUint32(bp.buf[btreeRightChildOff:], uint32(pid))
}

// NextLeaf returns the next leaf in the linked leaf chain.
func (bp *BTreePage) NextLeaf() PageID {
	return PageID(binary.LittleEndian.Uint32(bp.buf[btreeNextLeafOff:]))
}

// SetNextLeaf updates the next-leaf link.
func (bp *BTreePage) SetNextLeaf(pid PageID) {
	binary.LittleEndian.PutUint32(bp.buf[btreeNextLeafOff:], uint32(pid))
}

// PrevLeaf returns the previous leaf in the linked leaf chain.
func (bp *BTreePage) PrevLeaf() PageID {
	return PageID(binary.LittleEndian.Uint32(bp.buf[btreePrevLeafOff:]))
}

// SetPrevLeaf updates the previous-leaf link.
func (bp *BTreePage) SetPrevLeaf(pid PageID) {
	binary.LittleEndian.PutUint32(bp.buf[btreePrevLeafOff:], uint32(pid))
}

// Bytes returns the page's mutable backing buffer.
func (bp *BTreePage) Bytes() []byte { return bp.buf }

// ── Slotted-page helpers (custom offsets) ─────────────────────────────────

func (bp *BTreePage) slotCount() int {
	return int(binary.LittleEndian.Uint16(bp.buf[btreeSlotHdrOff:]))
}
func (bp *BTreePage) setSlotCount(n int) {
	binary.LittleEndian.PutUint16(bp.buf[btreeSlotHdrOff:], uint16(n))
}
func (bp *BTreePage) freeSpaceEnd() int {
	off := int(binary.LittleEndian.Uint16(bp.buf[btreeSlotHdrOff+2:]))
	// Zero denotes the end of a 64 KiB page, which does not fit in uint16.
	if off == 0 && bp.pageSize == MaxPageSize {
		return bp.pageSize
	}
	return off
}
func (bp *BTreePage) setFreeSpaceEnd(off int) {
	binary.LittleEndian.PutUint16(bp.buf[btreeSlotHdrOff+2:], uint16(off))
}
func (bp *BTreePage) slotDirEnd() int {
	return btreeSlotDirOff + bp.slotCount()*slotEntrySize
}
func (bp *BTreePage) freeSpace() int {
	return bp.freeSpaceEnd() - bp.slotDirEnd() - slotEntrySize
}

// btreeRecordCapacity is the total record-plus-slot budget of an empty B+Tree
// page. Split decisions must use this exact budget: a slot directory entry is
// allocated for every record, so counting only record payload bytes can still
// overfill the right-hand page after a split.
func btreeRecordCapacity(pageSize int) int {
	return pageSize - btreeSlotDirOff
}
func (bp *BTreePage) getSlotEntry(i int) SlotEntry {
	off := btreeSlotDirOff + i*slotEntrySize
	return SlotEntry{
		Offset: binary.LittleEndian.Uint16(bp.buf[off:]),
		Length: binary.LittleEndian.Uint16(bp.buf[off+2:]),
	}
}
func (bp *BTreePage) setSlotEntry(i int, e SlotEntry) {
	off := btreeSlotDirOff + i*slotEntrySize
	binary.LittleEndian.PutUint16(bp.buf[off:], e.Offset)
	binary.LittleEndian.PutUint16(bp.buf[off+2:], e.Length)
}
func (bp *BTreePage) getRecord(i int) []byte {
	e := bp.getSlotEntry(i)
	if e.Offset == 0 && e.Length == 0 {
		return nil
	}
	return bp.buf[int(e.Offset) : int(e.Offset)+int(e.Length)]
}

// reserveRecordAt allocates space within the page and shifts later slots.
func (bp *BTreePage) reserveRecordAt(pos, needed int) (int, error) {
	if bp.freeSpace() < needed {
		return 0, fmt.Errorf("btree page full: need %d, have %d free", needed, bp.freeSpace())
	}
	newEnd := bp.freeSpaceEnd() - needed
	bp.setFreeSpaceEnd(newEnd)

	sc := bp.slotCount()
	bp.setSlotCount(sc + 1)
	// Shift slots [pos..sc) right by one via a single bulk copy over the
	// slot-directory bytes -- copy() is memmove-safe for overlapping ranges,
	// so this replaces sc-pos per-slot decode/encode calls with one
	// contiguous move. freeSpace() above already reserves room for the
	// extra slot this shift grows into.
	if n := sc - pos; n > 0 {
		src := btreeSlotDirOff + pos*slotEntrySize
		dst := src + slotEntrySize
		nb := n * slotEntrySize
		copy(bp.buf[dst:dst+nb], bp.buf[src:src+nb])
	}
	bp.setSlotEntry(pos, SlotEntry{Offset: uint16(newEnd), Length: uint16(needed)})
	return newEnd, nil
}

// ───────────────────────────────────────────────────────────────────────────
// Internal page operations
// ───────────────────────────────────────────────────────────────────────────

// InternalEntry represents a key + left-child pointer for internal pages.
type InternalEntry struct {
	ChildID PageID
	Key     []byte
}

const internalRecordHeaderSize = 4 + 2 // child page ID and key length

func internalRecordFootprint(entry InternalEntry) int {
	return internalRecordHeaderSize + len(entry.Key) + slotEntrySize
}

// unmarshalInternalRecord parses an internal record.
func unmarshalInternalRecord(rec []byte) InternalEntry {
	child := PageID(binary.LittleEndian.Uint32(rec[0:4]))
	return InternalEntry{ChildID: child, Key: bytes.Clone(internalRecordKey(rec))}
}

// internalRecordKey borrows the key bytes for comparisons on a pinned page.
func internalRecordKey(rec []byte) []byte {
	kl := int(binary.LittleEndian.Uint16(rec[4:6]))
	return rec[6 : 6+kl]
}

// GetInternalEntry returns the i-th separator key and its left child.
func (bp *BTreePage) GetInternalEntry(i int) InternalEntry {
	return unmarshalInternalRecord(bp.getRecord(i))
}

// InsertInternalEntry inserts a separator key at the correct sorted position.
func (bp *BTreePage) InsertInternalEntry(entry InternalEntry) error {
	pos := bp.searchInternal(entry.Key)
	size := internalRecordHeaderSize + len(entry.Key)
	offset, err := bp.reserveRecordAt(pos, size)
	if err != nil {
		return err
	}
	rec := bp.buf[offset : offset+size]
	binary.LittleEndian.PutUint32(rec[0:4], uint32(entry.ChildID))
	binary.LittleEndian.PutUint16(rec[4:6], uint16(len(entry.Key)))
	copy(rec[6:], entry.Key)
	bp.setKeyCount(bp.KeyCount() + 1)
	return nil
}

// searchInternal returns the sorted insertion position for key.
func (bp *BTreePage) searchInternal(key []byte) int {
	sc := bp.slotCount()
	lo, hi := 0, sc
	for lo < hi {
		mid := (lo + hi) / 2
		if bytes.Compare(internalRecordKey(bp.getRecord(mid)), key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// FindChild returns the child PageID covering the given search key.
func (bp *BTreePage) FindChild(key []byte) PageID {
	return bp.SearchInternal(key)
}

// GetAllInternalEntries returns all separator entries in order.
func (bp *BTreePage) GetAllInternalEntries() []InternalEntry {
	sc := bp.slotCount()
	entries := make([]InternalEntry, sc)
	for i := 0; i < sc; i++ {
		entries[i] = bp.GetInternalEntry(i)
	}
	return entries
}

// ───────────────────────────────────────────────────────────────────────────
// Leaf page operations
// ───────────────────────────────────────────────────────────────────────────

// LeafEntry represents a key-value pair stored in a leaf page.
type LeafEntry struct {
	Key            []byte
	Value          []byte // inline value, or the inline tail of an overflow value
	Overflow       bool
	OverflowPageID PageID
	TotalSize      uint32
}

func leafRecordSize(entry LeafEntry) int {
	size := 2 + len(entry.Key) + 2 // key length, key, flags
	if entry.Overflow {
		return size + 4 + 4 + len(entry.Value)
	}
	return size + 2 + len(entry.Value) // inline value length and bytes
}

// marshalLeafRecord creates the wire format for a leaf record.
func marshalLeafRecord(entry LeafEntry) []byte {
	rec := make([]byte, leafRecordSize(entry))
	encodeLeafRecord(rec, entry)
	return rec
}

func encodeLeafRecord(rec []byte, entry LeafEntry) {
	kl := len(entry.Key)
	binary.LittleEndian.PutUint16(rec[0:2], uint16(kl))
	copy(rec[2:2+kl], entry.Key)
	off := 2 + kl
	if entry.Overflow {
		flags := leafFlagOverflow
		if len(entry.Value) != 0 {
			flags |= leafFlagOverflowTail
		}
		binary.LittleEndian.PutUint16(rec[off:off+2], flags)
		binary.LittleEndian.PutUint32(rec[off+2:off+6], uint32(entry.OverflowPageID))
		binary.LittleEndian.PutUint32(rec[off+6:off+10], entry.TotalSize)
		copy(rec[off+10:], entry.Value)
		return
	}
	binary.LittleEndian.PutUint16(rec[off:off+2], 0)
	binary.LittleEndian.PutUint16(rec[off+2:off+4], uint16(len(entry.Value)))
	copy(rec[off+4:], entry.Value)
}

func leafRecordFootprint(entry LeafEntry) int {
	return leafRecordSize(entry) + slotEntrySize
}

// unmarshalLeafRecord parses a leaf record.
func unmarshalLeafRecord(rec []byte) LeafEntry {
	entry := viewLeafRecord(rec)
	entry.Key = bytes.Clone(entry.Key)
	entry.Value = bytes.Clone(entry.Value)
	return entry
}

// viewLeafRecord borrows key and value bytes from a pinned, unmodified page.
func viewLeafRecord(rec []byte) LeafEntry {
	kl := int(binary.LittleEndian.Uint16(rec[0:2]))
	key := rec[2 : 2+kl]
	off := 2 + kl
	flags := binary.LittleEndian.Uint16(rec[off : off+2])
	if flags&leafFlagOverflow != 0 {
		opid := PageID(binary.LittleEndian.Uint32(rec[off+2 : off+6]))
		ts := binary.LittleEndian.Uint32(rec[off+6 : off+10])
		var tail []byte
		if flags&leafFlagOverflowTail != 0 {
			tail = rec[off+10:]
		}
		return LeafEntry{Key: key, Value: tail, Overflow: true, OverflowPageID: opid, TotalSize: ts}
	}
	vl := int(binary.LittleEndian.Uint16(rec[off+2 : off+4]))
	return LeafEntry{Key: key, Value: rec[off+4 : off+4+vl]}
}

// GetLeafEntry returns the i-th key-value pair.
func (bp *BTreePage) GetLeafEntry(i int) LeafEntry {
	return unmarshalLeafRecord(bp.getRecord(i))
}

// InsertLeafEntry inserts a key-value pair at the correct sorted position.
// Returns the slot index.
func (bp *BTreePage) InsertLeafEntry(entry LeafEntry) (int, error) {
	pos := bp.searchLeaf(entry.Key)
	if err := bp.insertLeafEntryAt(pos, entry); err != nil {
		return -1, err
	}
	return pos, nil
}

func (bp *BTreePage) insertLeafEntryAt(pos int, entry LeafEntry) error {
	size := leafRecordSize(entry)
	offset, err := bp.reserveRecordAt(pos, size)
	if err != nil {
		return err
	}
	encodeLeafRecord(bp.buf[offset:offset+size], entry)
	bp.setKeyCount(bp.KeyCount() + 1)
	return nil
}

// UpdateLeafEntry replaces the value at the given sorted position.
func (bp *BTreePage) UpdateLeafEntry(pos int, entry LeafEntry) error {
	rec := marshalLeafRecord(entry)
	old := bp.getSlotEntry(pos)
	if int(old.Length) >= len(rec) {
		// In-place.
		copy(bp.buf[old.Offset:], rec)
		for j := int(old.Offset) + len(rec); j < int(old.Offset)+int(old.Length); j++ {
			bp.buf[j] = 0
		}
		bp.setSlotEntry(pos, SlotEntry{Offset: old.Offset, Length: uint16(len(rec))})
		return nil
	}
	// Re-append.
	if bp.freeSpace()+slotEntrySize < len(rec) {
		return fmt.Errorf("leaf page full on update: need %d", len(rec))
	}
	newEnd := bp.freeSpaceEnd() - len(rec)
	copy(bp.buf[newEnd:], rec)
	bp.setFreeSpaceEnd(newEnd)
	bp.setSlotEntry(pos, SlotEntry{Offset: uint16(newEnd), Length: uint16(len(rec))})
	return nil
}

// DeleteLeafEntry removes the entry at position pos.
func (bp *BTreePage) DeleteLeafEntry(pos int) error {
	if pos < 0 || pos >= bp.slotCount() {
		return fmt.Errorf("delete: slot %d out of range", pos)
	}
	// Shift slots [pos+1..sc) left by one, same bulk-copy approach as
	// reserveRecordAt's right-shift.
	sc := bp.slotCount()
	if n := sc - 1 - pos; n > 0 {
		dst := btreeSlotDirOff + pos*slotEntrySize
		src := dst + slotEntrySize
		nb := n * slotEntrySize
		copy(bp.buf[dst:dst+nb], bp.buf[src:src+nb])
	}
	bp.setSlotEntry(sc-1, SlotEntry{})
	bp.setSlotCount(sc - 1)
	bp.setKeyCount(bp.KeyCount() - 1)
	return nil
}

// searchLeaf returns the sorted insertion position for key in a leaf.
func (bp *BTreePage) searchLeaf(key []byte) int {
	sc := bp.slotCount()
	lo, hi := 0, sc
	for lo < hi {
		mid := (lo + hi) / 2
		if bytes.Compare(bp.leafKeyAt(mid), key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// FindLeafEntry searches for an exact key match. Returns (index, true) or (-1, false).
func (bp *BTreePage) FindLeafEntry(key []byte) (int, bool) {
	pos := bp.searchLeaf(key)
	if pos < bp.slotCount() {
		if bytes.Equal(bp.leafKeyAt(pos), key) {
			return pos, true
		}
	}
	return -1, false
}

// leafKeyAt returns a view into the pinned page. It is used only by lookup
// code that does not let the slice escape the pager lifetime; the allocating
// GetLeafEntry remains available to mutation and inspection callers.
func (bp *BTreePage) leafKeyAt(i int) []byte {
	rec := bp.getRecord(i)
	kl := int(binary.LittleEndian.Uint16(rec[:2]))
	return rec[2 : 2+kl]
}

// leafValueAt returns an inline value, or overflow metadata and its inline tail.
// The returned view becomes invalid when the caller unpins the page.
func (bp *BTreePage) leafValueAt(i int) (value []byte, overflow bool, overflowPageID PageID, totalSize uint32) {
	rec := bp.getRecord(i)
	kl := int(binary.LittleEndian.Uint16(rec[:2]))
	off := 2 + kl
	flags := binary.LittleEndian.Uint16(rec[off : off+2])
	if flags&leafFlagOverflow != 0 {
		var tail []byte
		if flags&leafFlagOverflowTail != 0 {
			tail = rec[off+10:]
		}
		return tail, true, PageID(binary.LittleEndian.Uint32(rec[off+2 : off+6])), binary.LittleEndian.Uint32(rec[off+6 : off+10])
	}
	vl := int(binary.LittleEndian.Uint16(rec[off+2 : off+4]))
	return rec[off+4 : off+4+vl], false, InvalidPageID, 0
}

// GetAllLeafEntries returns all leaf entries in order.
func (bp *BTreePage) GetAllLeafEntries() []LeafEntry {
	sc := bp.slotCount()
	entries := make([]LeafEntry, sc)
	for i := 0; i < sc; i++ {
		entries[i] = bp.GetLeafEntry(i)
	}
	return entries
}

// ───────────────────────────────────────────────────────────────────────────
// Internal FindChild corrected — walks separators properly
// ───────────────────────────────────────────────────────────────────────────

// SearchInternal finds the child page for a given key in an internal node.
// Internal page layout: entries[0].child, entries[0].key, entries[1].child, ...
// Keys divide the key space: key < entry[0].key → entry[0].child,
// entry[i-1].key <= key < entry[i].key → entry[i].child,
// key >= entry[last].key → RightChild.
func (bp *BTreePage) SearchInternal(key []byte) PageID {
	// Binary search for the first entry whose key is strictly greater than
	// key, matching the linear scan's semantics exactly (entries are sorted
	// ascending, maintained by InsertInternalEntry's own binary-searched
	// insertion position in searchInternal below) but in O(log entries)
	// comparisons instead of O(entries) -- entries here is bounded by page
	// fanout, so this only matters once a tree has enough internal nodes for
	// that constant factor (up to ~200 comparisons per level on an 8KB page)
	// to add up across a root-to-leaf descent.
	sc := bp.slotCount()
	lo, hi := 0, sc
	for lo < hi {
		mid := (lo + hi) / 2
		if bytes.Compare(key, internalRecordKey(bp.getRecord(mid))) < 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	if lo < sc {
		rec := bp.getRecord(lo)
		return PageID(binary.LittleEndian.Uint32(rec[:4]))
	}
	return bp.RightChild()
}
