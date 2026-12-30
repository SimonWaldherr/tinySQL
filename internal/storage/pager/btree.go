package pager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
)

// ───────────────────────────────────────────────────────────────────────────
// BTree — transactional B+Tree built on top of the Pager
// ───────────────────────────────────────────────────────────────────────────
//
// This is the main key-value API. Each B+Tree is identified by its root
// page ID (persisted in the system catalog or superblock). All mutations
// happen within a transaction (txID) and are WAL-logged automatically.

// BTree represents a B+Tree stored in the pager.
type BTree struct {
	pager               *Pager
	root                PageID
	overflowThresh      int // preferred maximum encoded inline leaf record footprint
	packRightEdge       bool
	appendLeaf          PageID // last leaf written by an exclusive sequential builder
	compactOverflowTail bool
	usedOverflowTail    bool
}

// NewBTree creates a handle to an existing B+Tree with the given root.
// For a new tree, call CreateBTree first.
func NewBTree(p *Pager, root PageID) *BTree {
	return &BTree{
		pager:          p,
		root:           root,
		overflowThresh: overflowThresholdFor(p.pageSize),
	}
}

// overflowThresholdFor computes the preferred maximum encoded inline record
// footprint. It deliberately reserves most of a leaf page for neighbouring
// records, while Insert still makes the final decision from the complete wire
// representation (key, headers, value/reference and slot entry).
func overflowThresholdFor(pageSize int) int {
	t := btreeRecordCapacity(pageSize) / 4
	if t < 256 {
		t = 256
	}
	return t
}

// CreateBTree allocates a new B+Tree with an empty leaf root page.
// Must be called within a transaction.
func CreateBTree(p *Pager, txID TxID) (*BTree, error) {
	rootID, rootBuf := p.AllocPage()
	InitBTreePage(rootBuf, rootID, true)
	if err := p.writeTreePage(txID, rootID, rootBuf); err != nil {
		return nil, err
	}
	p.UnpinPage(rootID)
	return &BTree{pager: p, root: rootID, overflowThresh: overflowThresholdFor(p.pageSize)}, nil
}

// Root returns the root page ID.
func (bt *BTree) Root() PageID { return bt.root }

// ── Search ────────────────────────────────────────────────────────────────

// Get looks up a key. Returns (value, true) or (nil, false).
// Handles overflow pages transparently.
func (bt *BTree) Get(key []byte) ([]byte, bool, error) {
	leafID, buf, err := bt.findLeafPinned(key)
	if err != nil {
		return nil, false, err
	}
	defer bt.pager.UnpinPage(leafID)

	bp := WrapBTreePage(buf)
	pos, found := bp.FindLeafEntry(key)
	if !found {
		return nil, false, nil
	}
	value, overflow, overflowPageID, totalSize := bp.leafValueAt(pos)
	if overflow {
		// readOverflow already returns query-owned memory. Returning it directly
		// avoids the second full-value copy formerly made through GetValue.
		value, err = bt.readOverflow(overflowPageID, totalSize, value, nil)
		return value, true, err
	}
	// Inline values point into the pinned page cache and therefore still need
	// one defensive copy before the leaf is unpinned.
	return append([]byte(nil), value...), true, nil
}

// Contains reports whether key exists without loading or assembling its value.
// This matters for large overflow-backed rows when an index validator only
// needs to prove that a row locator resolves to a physical table entry.
func (bt *BTree) Contains(key []byte) (bool, error) {
	leafID, buf, err := bt.findLeafPinned(key)
	if err != nil {
		return false, err
	}
	defer bt.pager.UnpinPage(leafID)
	_, found := WrapBTreePage(buf).FindLeafEntry(key)
	return found, nil
}

// GetValue resolves key and invokes visit while the containing page remains
// pinned. Inline values are views into that page and must not be retained by
// visit. Overflow values are assembled into a temporary slice. This allows
// index locators and row codecs to decode directly from page memory without
// allocating a throw-away copy for every B+Tree comparison.
func (bt *BTree) GetValue(key []byte, visit func(value []byte) error) (bool, error) {
	return bt.getValue(key, func(value []byte, _ bool) error {
		return visit(value)
	})
}

// getValue is the ownership-aware variant used by typed row decoders. owned
// is true only for an assembled overflow value; inline values still point into
// the pinned leaf page for the duration of visit.
func (bt *BTree) getValue(key []byte, visit func(value []byte, owned bool) error) (bool, error) {
	return bt.getValueWithScratch(key, nil, visit)
}

func (bt *BTree) getValueWithScratch(key []byte, scratch *overflowReadScratch, visit func(value []byte, owned bool) error) (bool, error) {
	leafID, buf, err := bt.findLeafPinned(key)
	if err != nil {
		return false, err
	}
	defer bt.pager.UnpinPage(leafID)

	bp := WrapBTreePage(buf)
	pos, found := bp.FindLeafEntry(key)
	if !found {
		return false, nil
	}
	if err := bt.visitLeafValue(bp, pos, scratch, visit); err != nil {
		return false, err
	}
	return true, nil
}

func (bt *BTree) visitLeafValue(leaf *BTreePage, slot int, scratch *overflowReadScratch, visit func([]byte, bool) error) error {
	value, overflow, overflowPageID, totalSize := leaf.leafValueAt(slot)
	if overflow {
		var err error
		value, err = bt.readOverflow(overflowPageID, totalSize, value, scratch)
		if err != nil {
			return err
		}
	}
	return visit(value, overflow && scratch == nil)
}

// btreeLeafLookup keeps one leaf available across successive seeks. The caller
// must keep the tree stable until close. Nearby keys can reuse the leaf, and
// consecutive keys can also reuse the slot after the previous match.
type btreeLeafLookup struct {
	tree      BTree
	id        PageID
	leaf      BTreePage
	nextSlot  int
	pinned    bool
	readAhead *pageReadWindow
}

// A batch of nearby row IDs can visit many adjacent leaves. Follow the
// index as usual, allowing read-ahead only when the path actually reaches
// the previous leaf's successor. Scattered and unordered batches use the
// page cache alone.
func (bt *BTree) rowLookup(ids []int64) btreeLeafLookup {
	lookup := btreeLeafLookup{tree: *bt}
	p := bt.pager
	if !p.limits.adaptive || len(ids) < 128 || ids[0] < 0 || !p.useReadAhead() {
		return lookup
	}
	for i := 1; i < len(ids); i++ {
		if ids[i] <= ids[i-1] || ids[i]-ids[i-1] > 4 {
			return lookup
		}
	}
	lookup.readAhead = p.acquireScanWindow()
	lookup.readAhead.leafOnly = true
	lookup.readAhead.rowSpan = ids[len(ids)-1] - ids[0]
	lookup.readAhead.batchCRC = true
	return lookup
}

func (lookup *btreeLeafLookup) finishRowLookup() {
	lookup.close()
	if lookup.readAhead != nil {
		lookup.readAhead.release()
		lookup.readAhead = nil
	}
}

func (lookup *btreeLeafLookup) close() {
	if lookup.pinned {
		lookup.tree.pager.UnpinPage(lookup.id)
	}
	lookup.id, lookup.leaf, lookup.nextSlot, lookup.pinned = InvalidPageID, BTreePage{}, 0, false
}

func (lookup *btreeLeafLookup) seek(key []byte) (int, bool, error) {
	if lookup.id != InvalidPageID {
		slots := lookup.leaf.slotCount()
		if lookup.nextSlot < slots && bytes.Equal(key, lookup.leaf.leafKeyAt(lookup.nextSlot)) {
			slot := lookup.nextSlot
			lookup.nextSlot++
			return slot, true, nil
		}
		if slots == 0 || bytes.Compare(key, lookup.leaf.leafKeyAt(0)) < 0 ||
			bytes.Compare(key, lookup.leaf.leafKeyAt(slots-1)) > 0 {
			if w := lookup.readAhead; w != nil && w.leafOnly {
				w.highest, w.nextLeaf = lookup.id, lookup.leaf.NextLeaf()
			}
			lookup.close()
		}
	}
	if lookup.id == InvalidPageID {
		id, buf, pinned, err := lookup.tree.findLeafWithReadAhead(key, lookup.readAhead)
		if err != nil {
			return 0, false, err
		}
		lookup.id, lookup.leaf, lookup.pinned = id, *WrapBTreePage(buf), pinned
		// If a repeated ID range could fit, keep the leaves actually used.
		// The estimate assumes similar occupancy across the batch.
		if w := lookup.readAhead; !pinned && w != nil && w.rowSpan > 0 {
			p := lookup.tree.pager
			if slots := lookup.leaf.slotCount(); slots > 0 && w.rowSpan/int64(slots) < int64(p.pool.maxPages) {
				p.cacheReadAheadLeaf(id, buf)
			}
		}
	}
	slot, found := lookup.leaf.FindLeafEntry(key)
	if found {
		lookup.nextSlot = slot + 1
	}
	return slot, found, nil
}

func (lookup *btreeLeafLookup) visitValue(key []byte, scratch *overflowReadScratch, visit func([]byte, bool) error) (bool, error) {
	slot, found, err := lookup.seek(key)
	if err != nil || !found {
		return false, err
	}
	if err := lookup.tree.visitLeafValue(&lookup.leaf, slot, scratch, visit); err != nil {
		return false, err
	}
	return true, nil
}

// findLeaf traverses from root to the leaf page containing key.
func (bt *BTree) findLeaf(key []byte) (PageID, error) {
	pageID, _, err := bt.findLeafPinned(key)
	if err != nil {
		return InvalidPageID, err
	}
	bt.pager.UnpinPage(pageID)
	return pageID, nil
}

// findLeafPinned traverses to the leaf containing key and leaves that leaf
// pinned for the caller. Point lookups use it to avoid re-reading the leaf
// merely to inspect the record after the traversal has already reached it.
func (bt *BTree) findLeafPinned(key []byte) (PageID, []byte, error) {
	id, buf, _, err := bt.findLeafWithReadAhead(key, nil)
	return id, buf, err
}

func (bt *BTree) findLeafWithReadAhead(key []byte, window *pageReadWindow) (PageID, []byte, bool, error) {
	pageID := bt.root
	routes := &bt.pager.routes
	useRoutes := len(key) == 8 && len(routes.buckets) > 0
	var lastKey []byte
	if window != nil {
		lastKey = window.lastKey
	}
	for {
		known := false
		if useRoutes {
			child, hit := routes.lookup(pageID, uint64(ParseRowKey(key)))
			if hit && child != InvalidPageID {
				if lastKey != nil {
					last, _ := routes.lookup(pageID, uint64(ParseRowKey(lastKey)))
					window.prime(bt.pager, child, last)
				}
				pageID = child
				continue
			}
			known = hit
		}
		var buf []byte
		var err error
		// When resuming a stream, branch lookups may use already buffered
		// pages but must not displace the sequential leaf window.
		if window != nil && pageID != bt.root && (!window.leafOnly || pageID == window.nextLeaf || window.contains(pageID, bt.pager.pageSize)) {
			buf, err = window.page(bt.pager, pageID)
		}
		pinned := buf == nil && err == nil
		if pinned {
			buf, err = bt.pager.ReadPage(pageID)
		}
		if err != nil {
			return InvalidPageID, nil, false, err
		}
		bp := WrapBTreePage(buf)
		if bp.IsLeaf() {
			return pageID, buf, pinned, nil
		}
		if useRoutes && !known {
			routes.remember(pageID, bp)
		}
		child := bp.SearchInternal(key)
		if lastKey != nil {
			window.prime(bt.pager, child, bp.SearchInternal(lastKey))
		}
		if pinned {
			bt.pager.UnpinPage(pageID)
		}
		pageID = child
	}
}

// strictAppendLeaf locates the rightmost leaf after proving the keys
// are distinct and beyond the current maximum.
// The caller holds the backend write lock through verification and insertion.
func (bt *BTree) strictAppendLeaf(keys [][]byte) (PageID, error) {
	if len(keys) == 0 || len(keys[0]) == 0 {
		return InvalidPageID, nil
	}
	for i := 1; i < len(keys); i++ {
		if bytes.Compare(keys[i-1], keys[i]) >= 0 {
			return InvalidPageID, nil
		}
	}

	id, buf, err := bt.findLeafPinned(keys[0])
	if err != nil {
		return InvalidPageID, err
	}
	defer bt.pager.UnpinPage(id)
	leaf := WrapBTreePage(buf)
	slots := leaf.slotCount()
	if leaf.NextLeaf() == InvalidPageID &&
		(slots == 0 || bytes.Compare(leaf.leafKeyAt(slots-1), keys[0]) < 0) {
		return id, nil
	}
	return InvalidPageID, nil
}

// ── Insert ────────────────────────────────────────────────────────────────

// Insert adds or updates a key-value pair within the given transaction.
func (bt *BTree) Insert(txID TxID, key, value []byte) error {
	entry, err := bt.makeLeafEntry(txID, key, value)
	if err != nil {
		return err
	}

	return bt.insertIntoTree(txID, key, entry)
}

// leafEntryNeedsOverflow reports whether key/value should be stored as an
// overflow reference rather than inline in a leaf record, using the complete
// encoded record size for both representations. Value length alone is
// insufficient: a long key plus headers and the record's own slot-directory
// entry can make an otherwise modest BLOB impossible to place on a leaf page.
//
// The decision depends only on pageSize, key and value -- never on how full
// any particular destination page happens to be right now. A record that
// would only overflow because the current page is already busy needs a
// split, not an overflow: basing the choice on live free space would make
// overflow placement depend on insertion order and page-fill history, so the
// same row could round-trip through overflow on one import and stay inline
// on another. Every accepted inline record must therefore be sized against
// an *empty* page (btreeRecordCapacity), which is exactly what
// leafRecordFootprint against that capacity guarantees.
func leafEntryNeedsOverflow(pageSize, inlineLimit int, key, value []byte) bool {
	capacity := btreeRecordCapacity(pageSize)
	inlineSize := leafRecordFootprint(LeafEntry{Key: key, Value: value})
	if inlineSize > capacity {
		// Cannot be placed inline under any circumstance, even alone on an
		// otherwise empty page. This is not a preference: it is the only way
		// the record could ever be stored, short of erroring out entirely.
		return true
	}
	if inlineSize <= inlineLimit {
		return false
	}
	// Above the preferred threshold but still inline-able: only actually
	// switch to overflow if the reference form is both storable and smaller,
	// so a modest value with a very long key is not needlessly pushed out.
	overflowSize := leafRecordFootprint(LeafEntry{Key: key, Overflow: true, TotalSize: uint32(len(value))})
	return overflowSize <= capacity && overflowSize < inlineSize
}

// makeLeafEntry builds the inline or overflow leaf representation for
// key/value, writing the overflow chain when leafEntryNeedsOverflow says to.
func (bt *BTree) makeLeafEntry(txID TxID, key, value []byte) (LeafEntry, error) {
	if len(key) > int(^uint16(0)) {
		return LeafEntry{}, fmt.Errorf("btree key too large: %d bytes", len(key))
	}
	capacity := btreeRecordCapacity(bt.pager.pageSize)

	if leafEntryNeedsOverflow(bt.pager.pageSize, bt.overflowThresh, key, value) {
		if uint64(len(value)) > uint64(^uint32(0)) {
			return LeafEntry{}, fmt.Errorf("overflow value too large: %d bytes", len(value))
		}
		overflow := LeafEntry{Key: key, Overflow: true, TotalSize: uint32(len(value))}
		if overflowSize := leafRecordFootprint(overflow); overflowSize <= capacity {
			body := value
			if bt.compactOverflowTail {
				pageCapacity := OverflowCapacity(bt.pager.pageSize)
				remainder := len(value) % pageCapacity
				// Move a short final chunk into the leaf, keeping at least one
				// overflow page and the same footprint limit as an inline row.
				if len(value) > pageCapacity && remainder > 0 && overflowSize+remainder <= bt.overflowThresh {
					body = value[:len(value)-remainder]
					overflow.Value = value[len(body):]
				}
			}
			head, err := bt.writeOverflow(txID, body)
			if err != nil {
				return LeafEntry{}, err
			}
			overflow.OverflowPageID = head
			bt.usedOverflowTail = bt.usedOverflowTail || len(overflow.Value) > 0
			return overflow, nil
		}
		// The overflow reference itself does not fit -- only possible with an
		// enormous key -- so fall through to the inline check below, which
		// reports a precise error if inline does not fit either.
	}

	inline := LeafEntry{Key: key, Value: value}
	inlineSize := leafRecordFootprint(inline)
	if inlineSize <= capacity {
		return inline, nil
	}
	return LeafEntry{}, fmt.Errorf("btree leaf record too large: encoded %d bytes exceeds page capacity %d", inlineSize, capacity)
}

func (bt *BTree) insertIntoTree(txID TxID, key []byte, entry LeafEntry) error {
	if bt.packRightEdge && bt.appendLeaf != InvalidPageID {
		done, err := bt.tryCachedAppend(txID, entry)
		if done || err != nil {
			return err
		}
	}
	// Walk down to find the leaf.
	var pathBuf [8]PageID
	path, err := bt.pathToLeaf(key, pathBuf[:0])
	if err != nil {
		return err
	}

	leafID := path[len(path)-1]
	buf, err := bt.pager.ReadPage(leafID)
	if err != nil {
		return err
	}
	bp := WrapBTreePage(buf)

	// Check for existing key — update in place.
	pos, found := bp.FindLeafEntry(key)
	if found {
		// Free old overflow chain if the existing entry was overflow-stored.
		oldEntry := bp.GetLeafEntry(pos)
		if oldEntry.Overflow {
			bt.freeOverflowChain(oldEntry.OverflowPageID)
		}
		if err := bp.UpdateLeafEntry(pos, entry); err != nil {
			// Page full on update — need to split.
			bt.pager.UnpinPage(leafID)
			return bt.insertWithSplit(txID, path, entry)
		}
		err := bt.pager.writeTreePage(txID, leafID, buf)
		bt.pager.UnpinPage(leafID)
		return err
	}

	// New key — try inserting.
	if _, err := bp.InsertLeafEntry(entry); err != nil {
		// Leaf full — need split.
		bt.pager.UnpinPage(leafID)
		return bt.insertWithSplit(txID, path, entry)
	}

	err = bt.pager.writeTreePage(txID, leafID, buf)
	if err == nil && bt.packRightEdge && bp.NextLeaf() == InvalidPageID {
		bt.appendLeaf = leafID
	}
	bt.pager.UnpinPage(leafID)
	return err
}

// tryCachedAppend avoids traversing internal pages for a new maximum that
// fits in the last written leaf. Splits and unordered keys use the full path.
func (bt *BTree) tryCachedAppend(txID TxID, entry LeafEntry) (bool, error) {
	id := bt.appendLeaf
	buf, err := bt.pager.ReadPage(id)
	if err != nil {
		return false, err
	}
	defer bt.pager.UnpinPage(id)
	leaf := WrapBTreePage(buf)
	slots := leaf.slotCount()
	if leaf.NextLeaf() != InvalidPageID || leaf.freeSpace() < leafRecordSize(entry) ||
		(slots != 0 && bytes.Compare(leaf.leafKeyAt(slots-1), entry.Key) >= 0) {
		return false, nil
	}
	if err := leaf.insertLeafEntryAt(slots, entry); err != nil {
		return false, err
	}
	return true, bt.pager.writeTreePage(txID, id, buf)
}

func (bt *BTree) insertWithSplit(txID TxID, path []PageID, entry LeafEntry) error {
	// Read the full leaf.
	leafID := path[len(path)-1]
	buf, err := bt.pager.ReadPage(leafID)
	if err != nil {
		return err
	}
	defer bt.pager.UnpinPage(leafID)
	bp := WrapBTreePage(buf)

	// Collect all entries + new entry, sorted.
	count := bp.slotCount()
	inserted := false
	merged := make([]LeafEntry, 0, count+1)
	for i := 0; i < count; i++ {
		e := viewLeafRecord(bp.getRecord(i))
		if !inserted && bytes.Compare(entry.Key, e.Key) <= 0 {
			merged = append(merged, entry)
			inserted = true
		}
		if bytes.Equal(e.Key, entry.Key) {
			// Replace existing — free old overflow chain if any.
			if e.Overflow {
				bt.freeOverflowChain(e.OverflowPageID)
			}
			continue
		}
		merged = append(merged, e)
	}
	if !inserted {
		merged = append(merged, entry)
	}

	// The page may have failed to hold merged's entries only because
	// UpdateLeafEntry/InsertLeafEntry never reclaim a record's old slot when
	// it moves or is replaced -- dead space accumulates until the page is
	// rewritten from scratch, which is exactly what a split's "left" half
	// does below. Before paying for an actual split (a new sibling page and a
	// parent-separator update), check whether the *live* entries, freshly
	// packed with no dead space, still fit in one page; if so, rewrite this
	// leaf in place and stop. This is not an optimization only: a leaf with a
	// single entry has nowhere to send a "right" half at all, so
	// leafSplitIndex below would fail outright on the very case a bare
	// replace-of-the-only-key produces (merged has exactly one entry).
	capacity := btreeRecordCapacity(bt.pager.pageSize)
	mergedFootprint := 0
	for _, e := range merged {
		mergedFootprint += leafRecordFootprint(e)
	}
	if mergedFootprint <= capacity {
		freshBuf := make([]byte, bt.pager.pageSize)
		freshBP := InitBTreePage(freshBuf, leafID, true)
		for _, e := range merged {
			if _, err := freshBP.InsertLeafEntry(e); err != nil {
				return fmt.Errorf("leaf compaction insert: %w", err)
			}
		}
		freshBP.SetNextLeaf(bp.NextLeaf())
		freshBP.SetPrevLeaf(bp.PrevLeaf())
		return bt.pager.writeTreePage(txID, leafID, freshBuf)
	}

	// A new maximum can start the next leaf on its own when the rightmost
	// leaf is nearly full or the caller is building with ordered appends.
	// Interior splits and updates still balance the pages by encoded bytes.
	mid := len(merged) - 1
	nearlyFull := mergedFootprint-leafRecordFootprint(entry) >= 3*capacity/4
	if inserted || bp.NextLeaf() != InvalidPageID || (!bt.packRightEdge && !nearlyFull) {
		mid, err = bt.leafSplitIndex(merged)
		if err != nil {
			return err
		}
	}
	leftEntries := merged[:mid]
	rightEntries := merged[mid:]
	// Writing the left page overwrites the original key storage.
	splitKey := bytes.Clone(rightEntries[0].Key)

	// If only the new maximum moves, the original records and slots stay
	// in place. The left page only needs its next-leaf pointer updated.
	leftBuf, leftBP := buf, bp
	if inserted || mid != count {
		leftBuf = make([]byte, bt.pager.pageSize)
		leftBP = InitBTreePage(leftBuf, leafID, true)
		for _, e := range leftEntries {
			if _, err := leftBP.InsertLeafEntry(e); err != nil {
				return fmt.Errorf("split left insert: %w", err)
			}
		}
	}

	// Allocate right leaf.
	rightID, rightBuf := bt.pager.AllocPage()
	defer bt.pager.UnpinPage(rightID)
	rightBP := InitBTreePage(rightBuf, rightID, true)
	for _, e := range rightEntries {
		if _, err := rightBP.InsertLeafEntry(e); err != nil {
			return fmt.Errorf("split right insert: %w", err)
		}
	}

	// Link siblings.
	oldNext := bp.NextLeaf()
	leftBP.SetNextLeaf(rightID)
	leftBP.SetPrevLeaf(bp.PrevLeaf())
	rightBP.SetPrevLeaf(leafID)
	rightBP.SetNextLeaf(oldNext)

	// Write both leaves.
	if err := bt.pager.writeTreePage(txID, leafID, leftBuf); err != nil {
		return err
	}
	if err := bt.pager.writeTreePage(txID, rightID, rightBuf); err != nil {
		return err
	}

	// Update next leaf's prevLeaf pointer if it exists.
	if oldNext != InvalidPageID {
		nextBuf, err := bt.pager.ReadPage(oldNext)
		if err == nil {
			nextBP := WrapBTreePage(nextBuf)
			nextBP.SetPrevLeaf(rightID)
			if err := bt.pager.writeTreePage(txID, oldNext, nextBuf); err != nil {
				bt.pager.UnpinPage(oldNext)
				return err
			}
			bt.pager.UnpinPage(oldNext)
		}
	}

	// Propagate split upward before reusing the new rightmost leaf.
	if err := bt.insertIntoParent(txID, path[:len(path)-1], leafID, splitKey, rightID); err != nil {
		return err
	}
	if bt.packRightEdge && oldNext == InvalidPageID {
		bt.appendLeaf = rightID
	}
	return nil
}

func (bt *BTree) leafSplitIndex(entries []LeafEntry) (int, error) {
	if len(entries) < 2 {
		return 0, fmt.Errorf("cannot split leaf with %d entries", len(entries))
	}
	capacity := btreeRecordCapacity(bt.pager.pageSize)
	total := 0
	for _, entry := range entries {
		size := leafRecordFootprint(entry)
		if size > capacity {
			return 0, fmt.Errorf("leaf record footprint %d exceeds page capacity %d", size, capacity)
		}
		total += size
	}

	leftBytes := 0
	best, bestSkew := -1, 0
	for split := 1; split < len(entries); split++ {
		leftBytes += leafRecordFootprint(entries[split-1])
		rightBytes := total - leftBytes
		if leftBytes > capacity || rightBytes > capacity {
			continue
		}
		skew := leftBytes - rightBytes
		if skew < 0 {
			skew = -skew
		}
		if best == -1 || skew < bestSkew {
			best, bestSkew = split, skew
		}
	}
	if best == -1 {
		return 0, fmt.Errorf("cannot byte-balance %d leaf records into %d-byte pages", len(entries), capacity)
	}
	return best, nil
}

func (bt *BTree) insertIntoParent(txID TxID, path []PageID, leftID PageID, key []byte, rightID PageID) error {
	if len(path) == 0 {
		// Need a new root.
		return bt.createNewRoot(txID, leftID, key, rightID)
	}

	parentID := path[len(path)-1]
	buf, err := bt.pager.ReadPage(parentID)
	if err != nil {
		return err
	}
	bp := WrapBTreePage(buf)
	// Splitting the rightmost child adds a separator at the end. Every
	// previous separator and child remains valid in its original slot.
	n := bp.slotCount()
	separator := InternalEntry{Key: key, ChildID: leftID}
	if bp.RightChild() == leftID && bp.freeSpace() >= internalRecordFootprint(separator)-slotEntrySize &&
		(n == 0 || bytes.Compare(internalRecordKey(bp.getRecord(n-1)), key) < 0) {
		if err := bp.InsertInternalEntry(separator); err != nil {
			bt.pager.UnpinPage(parentID)
			return err
		}
		bp.SetRightChild(rightID)
		err := bt.pager.writeTreePage(txID, parentID, buf)
		bt.pager.UnpinPage(parentID)
		return err
	}
	entries, rightChild, err := internalEntriesAfterChildSplit(bp, leftID, key, rightID)
	bt.pager.UnpinPage(parentID)
	if err != nil {
		return err
	}

	// Rebuild from logical entries. This avoids fragmented slot space and keeps
	// the child pointer immediately right of the new separator correct.
	newBuf := make([]byte, bt.pager.pageSize)
	newBP := InitBTreePage(newBuf, parentID, false)
	if err := buildInternalPage(newBP, entries, rightChild); err == nil {
		return bt.pager.writeTreePage(txID, parentID, newBuf)
	}
	return bt.splitInternal(txID, path, entries, rightChild)
}

func internalEntriesAfterChildSplit(bp *BTreePage, leftID PageID, key []byte, rightID PageID) ([]InternalEntry, PageID, error) {
	n := bp.slotCount()
	keys := make([][]byte, n)
	children := make([]PageID, n+1)
	for i := 0; i < n; i++ {
		entry := bp.GetInternalEntry(i)
		keys[i] = entry.Key
		children[i] = entry.ChildID
	}
	children[n] = bp.RightChild()

	pos := -1
	for i, child := range children {
		if child == leftID {
			pos = i
			break
		}
	}
	if pos == -1 {
		return nil, InvalidPageID, fmt.Errorf("parent does not reference split child %d", leftID)
	}
	if (pos > 0 && bytes.Compare(keys[pos-1], key) >= 0) || (pos < len(keys) && bytes.Compare(key, keys[pos]) >= 0) {
		return nil, InvalidPageID, fmt.Errorf("split separator %q is out of parent order", key)
	}

	keys = append(keys, nil)
	copy(keys[pos+1:], keys[pos:])
	keys[pos] = key
	children = append(children, InvalidPageID)
	copy(children[pos+2:], children[pos+1:])
	children[pos+1] = rightID

	entries := make([]InternalEntry, len(keys))
	for i := range keys {
		entries[i] = InternalEntry{ChildID: children[i], Key: keys[i]}
	}
	return entries, children[len(children)-1], nil
}

func buildInternalPage(bp *BTreePage, entries []InternalEntry, rightChild PageID) error {
	for _, entry := range entries {
		if err := bp.InsertInternalEntry(entry); err != nil {
			return err
		}
	}
	bp.SetRightChild(rightChild)
	return nil
}

// splitInternal handles inserting a new separator into an internal page
// that has no room for it (insertIntoParent's InsertInternalEntry call
// already failed once by the time this runs). It merges the existing
// entries with the new one in sorted order, splits the merged list at its
// midpoint into a reused left page (parentID) and a freshly allocated right
// page, and pushes the middle key one level up via a recursive
// insertIntoParent call — the standard B+tree internal-split algorithm.
func (bt *BTree) splitInternal(txID TxID, path []PageID, entries []InternalEntry, rightChild PageID) error {
	parentID := path[len(path)-1]
	mid, err := bt.internalSplitIndex(entries)
	if err != nil {
		return err
	}
	pushUpKey := entries[mid].Key
	leftEntries := entries[:mid]
	rightEntries := entries[mid+1:]
	leftRightChild := entries[mid].ChildID

	// Rewrite left internal (reuse parentID).
	leftBuf := make([]byte, bt.pager.pageSize)
	leftBP := InitBTreePage(leftBuf, parentID, false)
	if err := buildInternalPage(leftBP, leftEntries, leftRightChild); err != nil {
		return fmt.Errorf("split internal left: %w", err)
	}

	// Allocate right internal.
	newRightID, rightBuf := bt.pager.AllocPage()
	rightInternalBP := InitBTreePage(rightBuf, newRightID, false)
	if err := buildInternalPage(rightInternalBP, rightEntries, rightChild); err != nil {
		return fmt.Errorf("split internal right: %w", err)
	}

	// Write both pages.
	if err := bt.pager.writeTreePage(txID, parentID, leftBuf); err != nil {
		return err
	}
	if err := bt.pager.writeTreePage(txID, newRightID, rightBuf); err != nil {
		return err
	}
	bt.pager.UnpinPage(newRightID)

	// Push separator up.
	return bt.insertIntoParent(txID, path[:len(path)-1], parentID, pushUpKey, newRightID)
}

func (bt *BTree) internalSplitIndex(entries []InternalEntry) (int, error) {
	if len(entries) < 3 {
		return 0, fmt.Errorf("cannot split internal page with %d entries", len(entries))
	}
	capacity := btreeRecordCapacity(bt.pager.pageSize)
	total := 0
	for _, entry := range entries {
		size := internalRecordFootprint(entry)
		if size > capacity {
			return 0, fmt.Errorf("internal record footprint %d exceeds page capacity %d", size, capacity)
		}
		total += size
	}

	leftBytes := 0
	best, bestSkew := -1, 0
	for mid := 1; mid < len(entries)-1; mid++ {
		leftBytes += internalRecordFootprint(entries[mid-1])
		rightBytes := total - leftBytes - internalRecordFootprint(entries[mid])
		if leftBytes > capacity || rightBytes > capacity {
			continue
		}
		skew := leftBytes - rightBytes
		if skew < 0 {
			skew = -skew
		}
		if best == -1 || skew < bestSkew {
			best, bestSkew = mid, skew
		}
	}
	if best == -1 {
		return 0, fmt.Errorf("cannot byte-balance %d internal records into %d-byte pages", len(entries), capacity)
	}
	return best, nil
}

func (bt *BTree) createNewRoot(txID TxID, leftID PageID, key []byte, rightID PageID) error {
	rootID, rootBuf := bt.pager.AllocPage()
	rootBP := InitBTreePage(rootBuf, rootID, false)
	if err := rootBP.InsertInternalEntry(InternalEntry{ChildID: leftID, Key: key}); err != nil {
		return err
	}
	rootBP.SetRightChild(rightID)
	if err := bt.pager.writeTreePage(txID, rootID, rootBuf); err != nil {
		return err
	}
	bt.pager.UnpinPage(rootID)
	bt.root = rootID
	return nil
}

// ── Delete ────────────────────────────────────────────────────────────────

// Delete removes a key from the B+Tree.
func (bt *BTree) Delete(txID TxID, key []byte) (bool, error) {
	leafID, err := bt.findLeaf(key)
	if err != nil {
		return false, err
	}
	buf, err := bt.pager.ReadPage(leafID)
	if err != nil {
		return false, err
	}
	bp := WrapBTreePage(buf)

	pos, found := bp.FindLeafEntry(key)
	if !found {
		bt.pager.UnpinPage(leafID)
		return false, nil
	}

	// If overflow, free overflow pages.
	entry := bp.GetLeafEntry(pos)
	if entry.Overflow {
		bt.freeOverflowChain(entry.OverflowPageID)
	}

	if err := bp.DeleteLeafEntry(pos); err != nil {
		bt.pager.UnpinPage(leafID)
		return false, err
	}

	err = bt.pager.writeTreePage(txID, leafID, buf)
	bt.pager.UnpinPage(leafID)
	if err != nil {
		return false, err
	}
	return true, nil
}

// ── Range scan ────────────────────────────────────────────────────────────

// ScanRange calls fn for each key-value pair where startKey <= key <= endKey.
// If endKey is nil, scans to the end. If fn returns false, the scan stops.
func (bt *BTree) ScanRange(startKey, endKey []byte, fn func(key, value []byte) bool) error {
	return bt.scanRange(startKey, endKey, func(key, value []byte, _ bool) bool {
		return fn(key, value)
	})
}

// scanRange is the ownership-aware scan used by row decoders. owned is true
// for an assembled overflow value and false for an inline leaf-page view.
func (bt *BTree) scanRange(startKey, endKey []byte, fn func(key, value []byte, owned bool) bool) error {
	return bt.scanRangeSeeking(startKey, endKey, nil, fn)
}

// scanRangeSeeking lets a scan skip records before reading their values. A
// selector can accept the current key, stop, or supply a strictly greater
// lower bound. It must keep that bound separate from the pinned page.
func (bt *BTree) scanRangeSeeking(startKey, endKey []byte, selectKey func([]byte) (seek []byte, stop bool), fn func(key, value []byte, owned bool) bool) error {
	return bt.scanRangeWithScratch(startKey, endKey, selectKey, nil, fn)
}

// Inline values and overflow values assembled in scratch are borrowed until
// the callback returns. Larger overflow values have their own allocation.
func (bt *BTree) scanRangeWithScratch(startKey, endKey []byte, selectKey func([]byte) (seek []byte, stop bool), scratch *overflowReadScratch, fn func(key, value []byte, owned bool) bool) error {
	p := bt.pager
	var leafWindow, seekWindow *pageReadWindow
	if scratch != nil && selectKey == nil {
		leafWindow, seekWindow = scratch.leafWindow, scratch.leafWindow
		if leafWindow == nil && scratch.readAhead != nil {
			// Callbacks can read overflow pages while borrowing a leaf.
			// Their windows must be independent.
			leafWindow = p.acquireScanWindow()
			defer leafWindow.release()
			if scratch.rowLimit > 1 && len(startKey) == 8 {
				leafWindow.batchCRC = true
				leafWindow.lastKey = RowKey(ParseRowKey(startKey) + int64(scratch.rowLimit-1))
				seekWindow = leafWindow
			}
		}
	}
	leafID, buf, pinned, err := bt.findLeafWithReadAhead(startKey, seekWindow)
	if err != nil {
		return err
	}
	defer func() {
		if pinned {
			p.UnpinPage(leafID)
		}
	}()
	if leafWindow != nil {
		leafWindow.highest = leafID
		leafWindow.batchCRC = true
	}

	slot := WrapBTreePage(buf).searchLeaf(startKey)
	// Estimate the remaining leaves after the first seek. The limit is a
	// read-ahead hint only, as variable-size rows can span more leaves.
	if leafWindow != nil && scratch.rowLimit > 0 {
		if n := WrapBTreePage(buf).slotCount(); n > 0 {
			leafWindow.maxPages = (scratch.rowLimit - 1) / n
			if slot+(scratch.rowLimit-1)%n >= n {
				leafWindow.maxPages++
			}
			leafWindow.maxPages = max(1, leafWindow.maxPages)
		}
	}
leaves:
	for leafID != InvalidPageID {
		bp := WrapBTreePage(buf)
		sc := bp.slotCount()

		for slot < sc {
			// leafKeyAt/leafValueAt are the same zero-copy page views Get/
			// getValue already use for point lookups: GetLeafEntry
			// unconditionally deep-copies the whole record (see
			// unmarshalLeafRecord), which every scanRange caller here either
			// discards after this call or explicitly copies itself
			// (unmarshalRow's copyBytes path, or an explicit append/string
			// conversion) -- so that copy was pure waste on top of the one a
			// caller that actually needs to retain the data already makes.
			// Safe because the page stays pinned for this whole per-leaf
			// loop, matching the "owned" contract already documented above.
			key := bp.leafKeyAt(slot)
			if endKey != nil && bytes.Compare(key, endKey) > 0 {
				return nil
			}
			if selectKey != nil {
				seek, stop := selectKey(key)
				if stop || (seek != nil && endKey != nil && bytes.Compare(seek, endKey) > 0) {
					return nil
				}
				if seek != nil {
					if bytes.Compare(seek, key) <= 0 {
						return errors.New("range scan seek must advance")
					}
					// When the leading coordinate is almost unique, a seek
					// often skips just one slot. Keep that case linear.
					if slot+1 < sc && bytes.Compare(seek, bp.leafKeyAt(slot+1)) <= 0 {
						slot++
						continue
					}
					if bytes.Compare(seek, bp.leafKeyAt(sc-1)) <= 0 {
						slot = bp.searchLeaf(seek)
						continue
					}
					p.UnpinPage(leafID)
					pinned = false
					leafID, buf, err = bt.findLeafPinned(seek)
					if err != nil {
						return err
					}
					pinned = true
					slot = WrapBTreePage(buf).searchLeaf(seek)
					continue leaves
				}
			}
			val, overflow, overflowPageID, totalSize := bp.leafValueAt(slot)
			if overflow {
				val, err = bt.readOverflow(overflowPageID, totalSize, val, scratch)
				if err != nil {
					return err
				}
			}
			if !fn(key, val, overflow && !scratch.reusesValue(totalSize)) {
				return nil
			}
			slot++
		}

		nextLeaf := bp.NextLeaf()
		if pinned {
			p.UnpinPage(leafID)
			pinned = false
		}
		leafID = nextLeaf
		if leafID != InvalidPageID {
			buf = nil
			if leafWindow != nil {
				buf, err = leafWindow.page(p, leafID)
				if leafWindow.maxPages > 1 {
					leafWindow.maxPages--
				}
				if err != nil {
					return err
				}
			}
			if buf == nil {
				buf, err = p.ReadPage(leafID)
				if err != nil {
					return err
				}
				pinned = true
			}
			slot = 0
		}
	}
	return nil
}

// ── Overflow chain I/O ───────────────────────────────────────────────────

// writeOverflow splits data into page-sized chunks and chains them into a
// singly-linked list of overflow pages (for values too large to fit inline
// in a leaf record), returning the head page ID. Each page's NextOverflow
// pointer must reference the *next* page's ID, which isn't known until that
// next page is allocated — so the loop lags one page behind: it allocates
// page N, then (on the following iteration, once page N+1 exists) sets page
// N's NextOverflow to N+1's ID and writes page N to disk. prevBuf/prevID
// hold that one-page-behind state. The final page has no successor, so it's
// written once after the loop exits instead of inside it.
func (bt *BTree) writeOverflow(txID TxID, data []byte) (PageID, error) {
	if bt.compactOverflowTail {
		return bt.pager.writeArtifactOverflow(data)
	}
	cap := OverflowCapacity(bt.pager.pageSize)
	var headID PageID
	var prevBuf []byte
	var prevID PageID

	for off := 0; off < len(data); off += cap {
		end := off + cap
		if end > len(data) {
			end = len(data)
		}
		chunk := data[off:end]

		pid, buf := bt.pager.AllocPage()
		op := InitOverflowPage(buf, pid)
		if err := op.SetData(chunk); err != nil {
			return 0, err
		}

		if prevBuf != nil {
			prevOP := WrapOverflowPage(prevBuf)
			prevOP.SetNextOverflow(pid)
			if err := bt.pager.writeTreePage(txID, prevID, prevBuf); err != nil {
				return 0, err
			}
			bt.pager.UnpinPage(prevID)
		} else {
			headID = pid
		}

		prevBuf = buf
		prevID = pid
	}

	// The last page in the chain was never written above (its NextOverflow
	// is left at the zero value, InvalidPageID, correctly marking chain end).
	if prevBuf != nil {
		if err := bt.pager.writeTreePage(txID, prevID, prevBuf); err != nil {
			return 0, err
		}
		bt.pager.UnpinPage(prevID)
	}

	return headID, nil
}

const (
	overflowReadBatchPages  = 32
	overflowScratchMaxValue = 256 << 10
	auditReadAheadBytes     = 128 << 10
	auditReadAheadMinSize   = 4 << 20
)

type overflowReadScratch struct {
	value      []byte
	pages      []byte
	readAhead  *pageReadWindow
	leafWindow *pageReadWindow // optional cursor-owned window across batches
	rowLimit   int             // sizing hint for bounded sequential scans
	ctx        context.Context
	keepColumn func(int) bool // optional projection for borrowed row scans
}

func (s *overflowReadScratch) reusesValue(size uint32) bool {
	return s != nil && (size <= overflowScratchMaxValue || s.keepColumn != nil)
}

func (p *Pager) auditOverflowScratch() overflowReadScratch {
	if p.useReadAhead() {
		return overflowReadScratch{readAhead: new(pageReadWindow)}
	}
	return overflowReadScratch{}
}

// Small archives already fit in a few frames. A sequential row scan can
// borrow a separate overflow window without invalidating the current leaf.
func (p *Pager) useReadAhead() bool {
	if p.limits.adaptive {
		return p.readOnly && p.limits.scanPages >= 2 && p.Superblock().PageCount >= uint64(2*p.limits.startPages)
	}
	return p.readOnly && p.Superblock().PageCount >= uint64(auditReadAheadMinSize/p.pageSize)
}

func (p *Pager) rowScanScratch(ctx context.Context, sequential bool) overflowReadScratch {
	s := overflowReadScratch{ctx: ctx}
	if sequential && p.useReadAhead() {
		s.readAhead = p.acquireScanWindow()
	}
	return s
}

func (s *overflowReadScratch) releaseWindow() {
	if s.readAhead != nil {
		s.readAhead.release()
		s.readAhead = nil
	}
}

var scanPageWindows sync.Pool

func (p *Pager) acquireScanWindow() *pageReadWindow {
	if w, _ := scanPageWindows.Get().(*pageReadWindow); w != nil {
		if cap(w.pages) > p.limits.scanPages*p.pageSize {
			// A small cache must not inherit a larger profile's scratch.
			w.pages = nil
		}
		return w
	}
	return new(pageReadWindow)
}

func (w *pageReadWindow) release() {
	// Reset the verified range and high-water mark even on early return.
	*w = pageReadWindow{pages: w.pages[:0]}
	scanPageWindows.Put(w)
}

// pageReadWindow is private to one read-only scan. Nearby forward reads
// can share one physical read while unrelated pages stay on the normal pager
// path. Verify the CRC of each page the caller consumes.
type pageReadWindow struct {
	pages    []byte
	first    PageID
	highest  PageID
	batchCRC bool
	leafOnly bool
	nextLeaf PageID
	lastKey  []byte // upper row key for the initial seek only
	maxPages int    // caller expects a short run of leaves
	rowSpan  int64  // last minus first ID in a nearby lookup batch
	verified int    // length of the checksum-verified prefix of pages
	used     int    // distinct forward pages consumed from the current run
}

func (w *pageReadWindow) checkedPage(offset, pageSize int) ([]byte, error) {
	page := w.pages[offset : offset+pageSize]
	if offset < w.verified {
		return page, nil
	}
	// A mismatched or unsupported group is checked page by page. A scan
	// must only report corruption in pages it actually consumes.
	if w.batchCRC && offset == w.verified && verifyPageGroup(w.pages[offset:], pageSize) {
		w.verified += 4 * pageSize
		return page, nil
	}
	return page, VerifyPageCRC(page)
}

func (w *pageReadWindow) contains(id PageID, pageSize int) bool {
	return id >= w.first && uint64(id-w.first) < uint64(len(w.pages)/pageSize)
}

func (w *pageReadWindow) page(p *Pager, id PageID) ([]byte, error) {
	previous := w.highest
	w.highest = max(previous, id)
	if w.contains(id, p.pageSize) {
		if id > previous {
			w.used++
		}
		offset := int(id-w.first) * p.pageSize
		return w.checkedPage(offset, p.pageSize)
	}
	windowPages := p.limits.startPages
	// Revisits beyond the window use the cache. In normalized archives,
	// successive coordinates can repeatedly revisit shared image payloads.
	if previous == InvalidPageID || id <= previous || id-previous > PageID(windowPages) || p.pageCached(id) {
		return nil, nil
	}
	if p.limits.adaptive {
		// Avoid speculative reads for scattered seeks. Double the window
		// only when we stepped off the end of a well-used physical run.
		// Allow one intervening page for branches between adjacent leaves.
		if id-previous > 2 || windowPages < 2 {
			return nil, nil
		}
		n := len(w.pages) / p.pageSize
		if n > 0 && w.used*4 >= n*3 && uint64(id-w.first) <= uint64(n+1) {
			windowPages = min(p.limits.scanPages, 2*n)
		}
		if w.leafOnly {
			// Short ID lists and paused consumers need smaller windows.
			windowPages = min(windowPages, (256<<10)/p.pageSize)
		}
	}
	if w.maxPages > 0 {
		windowPages = min(windowPages, w.maxPages)
	}
	if !w.fill(p, id, windowPages) {
		return nil, nil
	}
	return w.checkedPage(0, p.pageSize)
}

// When both range endpoints fall under one branch, its child pointers
// bound a possible run. Fetch the first page with its neighbors. The
// search still follows the tree and checks every page it actually uses.
func (w *pageReadWindow) prime(p *Pager, first, last PageID) {
	if last <= first || len(w.pages) != 0 || p.limits.startPages < 2 || p.pageCached(first) {
		return
	}
	w.fill(p, first, int(min(uint64(p.limits.startPages), uint64(last-first)+1)))
}

func (w *pageReadWindow) fill(p *Pager, id PageID, windowPages int) bool {
	pageCount := p.Superblock().PageCount
	if uint64(id)+1 >= pageCount {
		return false
	}
	count := int(min(uint64(windowPages), pageCount-uint64(id)))
	w.pages = w.pages[:0]
	pages, err := p.readContiguousPagesRaw(id, count, w.pages)
	if err != nil {
		// A short physical read can include a valid requested page. Let the
		// ordinary pager decide whether that individual read can succeed.
		return false
	}
	w.first, w.pages, w.verified, w.used = id, pages, 0, 1
	w.highest = id
	return true
}

func (bt *BTree) readOverflow(headID PageID, totalSize uint32, tail []byte, scratch *overflowReadScratch) ([]byte, error) {
	maxInt := int(^uint(0) >> 1)
	if uint64(totalSize) > uint64(maxInt) {
		return nil, fmt.Errorf("overflow value size %d does not fit in memory", totalSize)
	}
	if tail != nil {
		if len(tail) == 0 || uint64(len(tail)) >= uint64(totalSize) {
			return nil, fmt.Errorf("overflow chain %d has invalid tail size %d for value of %d bytes", headID, len(tail), totalSize)
		}
		if bt.pager.Superblock().FeatureFlags&FeatureOverflowTail == 0 {
			return nil, fmt.Errorf("overflow chain %d has a tail without the overflow-tail feature", headID)
		}
	}
	targetSize := int(totalSize) - len(tail)
	var result []byte
	var pages []byte
	var readAhead *pageReadWindow
	if scratch != nil {
		pages = scratch.pages
		readAhead = scratch.readAhead
	}
	// A projected scan can validate a large chain without staging the
	// payloads of unrequested fields. Retain at most the ordinary scratch
	// budget between rows.
	var projection overflowProjection
	project := scratch != nil && scratch.keepColumn != nil && totalSize > overflowScratchMaxValue
	if project {
		projection = overflowProjection{keep: scratch.keepColumn, offset: 2}
		result = scratch.value[:0]
		if readAhead == nil && bt.pager.readOnly {
			readAhead = bt.pager.acquireScanWindow()
			scratch.readAhead = readAhead
		}
		if readAhead != nil {
			// A projected chain spans many pages. Validate neighboring
			// pages together when they share the read window.
			readAhead.batchCRC = true
		}
	} else if scratch.reusesValue(totalSize) {
		if size := int(totalSize); size > cap(scratch.value) {
			capacity := max(size, min(2*cap(scratch.value), overflowScratchMaxValue))
			scratch.value = make([]byte, 0, capacity)
		}
		result = scratch.value[:0]
	} else {
		result = make([]byte, 0, int(totalSize))
	}
	pid := headID
	// Only the first, cold overflow page needs the cache-affinity check. Once
	// a chain is warm, retain the normal pager path without taking an extra
	// buffer-pool lock for every following overflow page.
	coalesceColdTail := readAhead == nil && targetSize > OverflowCapacity(bt.pager.pageSize) && bt.pager.readOnly && !bt.pager.pageCached(headID)
	var run overflowRunRead
	if coalesceColdTail && scratch == nil {
		count := 1 + (targetSize-1)/OverflowCapacity(bt.pager.pageSize)
		if count <= pointRunBytes/bt.pager.pageSize {
			run.count = count
			defer run.release()
		}
	}
	bodyRead := 0
	for pid != InvalidPageID {
		if scratch != nil && scratch.ctx != nil && scratch.ctx.Err() != nil {
			return nil, context.Cause(scratch.ctx)
		}
		var buf []byte
		var err error
		if readAhead != nil {
			buf, err = readAhead.page(bt.pager, pid)
		}
		if run.buf != nil && pid >= headID && uint64(pid-headID) < uint64(run.count) {
			offset := int(pid-headID) * bt.pager.pageSize
			buf = run.buf[offset : offset+bt.pager.pageSize]
			err = VerifyPageCRC(buf)
		}
		pinned := buf == nil && err == nil
		if pinned && pid == headID && run.count > 0 {
			buf, err = bt.pager.readPageWithRun(pid, &run)
			coalesceColdTail = false
		} else if pinned {
			buf, err = bt.pager.ReadPage(pid)
		}
		if err != nil {
			return nil, err
		}
		data, next, pageErr := overflowPageContents(pid, buf)
		if pageErr == nil {
			if len(data) > targetSize-bodyRead {
				pageErr = fmt.Errorf("overflow chain %d exceeds declared body size %d", headID, targetSize)
			} else {
				bodyRead += len(data)
				if project {
					result = projection.appendPage(result, data, int(totalSize)-bodyRead)
				} else {
					result = append(result, data...)
				}
			}
		}
		if pinned {
			bt.pager.UnpinPage(pid)
		}
		if pageErr != nil {
			return nil, pageErr
		}
		if bodyRead == targetSize {
			if next != InvalidPageID {
				return nil, fmt.Errorf("overflow chain %d exceeds declared body size %d", headID, targetSize)
			}
			if project {
				tail = tail[projection.skip:]
				if cap(result) <= overflowScratchMaxValue {
					scratch.value = result[:0]
				}
			}
			return append(result, tail...), nil
		}

		// Immutable artifacts commonly allocate BLOB overflow pages in one
		// contiguous run. Coalesce only a cold tail; mutable pagers must retain
		// transaction/cache semantics, and warm tails stay on the existing LRU
		// path. A non-contiguous chain cleanly falls back to one-page reads.
		if coalesceColdTail && next == pid+1 {
			pid, err = bt.readContiguousOverflowTail(next, targetSize, &result, &pages)
			bodyRead = len(result)
			if scratch != nil {
				scratch.pages = pages
			} else {
				// Point reads keep no scratch. The tail buffer never aliases
				// the result, even if a partial read failed validation.
				recycleReadOnlyPageBuffer(pages)
			}
			if err != nil {
				return nil, err
			}
			coalesceColdTail = false
			continue
		}
		pid = next
	}
	if bodyRead != targetSize {
		return nil, fmt.Errorf("overflow chain %d has %d bytes, want %d", headID, bodyRead, targetSize)
	}
	return append(result, tail...), nil
}

// readContiguousOverflowTail advances through a physically adjacent overflow
// run. It only validates pages actually reached by the logical next pointer;
// a non-adjacent successor simply returns to the ordinary pager path.
func (bt *BTree) readContiguousOverflowTail(pid PageID, targetSize int, result, scratch *[]byte) (PageID, error) {
	pageSize := bt.pager.pageSize
	capacity := OverflowCapacity(pageSize)
	for pid != InvalidPageID && len(*result) < targetSize {
		remaining := targetSize - len(*result)
		remainingPages := 1 + (remaining-1)/capacity
		batchPages := min(remainingPages, bt.pager.limits.tailPages)
		readBuffer := *scratch
		// Unfilled space in the owned output can also hold physical pages.
		// Each append copies at most one page's payload into the compacted
		// prefix, leaving the following page intact for verification.
		inResult := remaining >= pageSize
		if inResult {
			batchPages = min(batchPages, remaining/pageSize)
			readBuffer = (*result)[len(*result):targetSize:targetSize]
		} else if batchPages == 1 && cap(readBuffer) < pageSize {
			// A partial tail needs one physical page beyond the output space.
			// Keep it separate from the result and reusable even on read errors.
			readBuffer = takeReadOnlyPageBuffer(pageSize)
			*scratch = readBuffer
		}
		buf, err := bt.pager.readContiguousPagesRaw(pid, batchPages, readBuffer)
		if err != nil {
			// The physical read can reach EOF when a logically valid chain
			// jumps elsewhere. Revert to the established one-page path, which
			// remains the correctness fallback for every non-contiguous case.
			return pid, nil
		}
		if !inResult {
			*scratch = buf
		}
		batchStart := pid
		for index := 0; index < batchPages; index++ {
			pageID := PageID(uint64(batchStart) + uint64(index))
			page := buf[index*pageSize : (index+1)*pageSize]
			if err := VerifyPageCRC(page); err != nil {
				return InvalidPageID, err
			}
			data, next, err := overflowPageContents(pageID, page)
			if err != nil {
				return InvalidPageID, err
			}
			if len(data) > targetSize-len(*result) {
				return InvalidPageID, fmt.Errorf("overflow chain exceeds declared size %d", targetSize)
			}
			*result = append(*result, data...)
			if len(*result) == targetSize {
				if next != InvalidPageID {
					return InvalidPageID, fmt.Errorf("overflow chain exceeds declared size %d", targetSize)
				}
				return InvalidPageID, nil
			}
			if next != pageID+1 {
				return next, nil
			}
			pid = next
		}
	}
	return pid, nil
}

func overflowPageContents(id PageID, buf []byte) ([]byte, PageID, error) {
	if len(buf) < overflowDataOff {
		return nil, InvalidPageID, fmt.Errorf("overflow page %d is shorter than its header", id)
	}
	header := UnmarshalHeader(buf)
	if header.Type != PageTypeOverflow {
		return nil, InvalidPageID, fmt.Errorf("page %d has type %s, want overflow", id, header.Type)
	}
	if header.ID != id {
		return nil, InvalidPageID, fmt.Errorf("overflow page id %d, want %d", header.ID, id)
	}
	op := WrapOverflowPage(buf)
	if dataLen := op.DataLen(); dataLen > OverflowCapacity(len(buf)) {
		return nil, InvalidPageID, fmt.Errorf("overflow page %d data length %d exceeds capacity", id, dataLen)
	}
	return op.Data(), op.NextOverflow(), nil
}

func (bt *BTree) freeOverflowChain(headID PageID) {
	pid := headID
	for pid != InvalidPageID {
		buf, err := bt.pager.ReadPage(pid)
		if err != nil {
			break
		}
		op := WrapOverflowPage(buf)
		next := op.NextOverflow()
		bt.pager.UnpinPage(pid)
		bt.pager.FreePage(pid)
		pid = next
	}
}

// FreeAllPages recursively frees every page owned by this B+Tree
// (internal nodes, leaf nodes, and overflow chains). After this call
// the tree is invalid and must not be used.
func (bt *BTree) FreeAllPages() {
	bt.freeSubtree(bt.root)
}

func (bt *BTree) freeSubtree(pid PageID) {
	if pid == InvalidPageID {
		return
	}
	buf, err := bt.pager.ReadPage(pid)
	if err != nil {
		return
	}
	bp := WrapBTreePage(buf)

	if bp.IsLeaf() {
		// Free any overflow chains in this leaf.
		sc := bp.slotCount()
		for i := 0; i < sc; i++ {
			entry := bp.GetLeafEntry(i)
			if entry.Overflow {
				bt.freeOverflowChain(entry.OverflowPageID)
			}
		}
		bt.pager.UnpinPage(pid)
		bt.pager.FreePage(pid)
		return
	}

	// Internal node — recurse into children.
	sc := bp.slotCount()
	children := make([]PageID, 0, sc+1)
	for i := 0; i < sc; i++ {
		ie := bp.GetInternalEntry(i)
		children = append(children, ie.ChildID)
	}
	children = append(children, bp.RightChild())
	bt.pager.UnpinPage(pid)

	for _, child := range children {
		bt.freeSubtree(child)
	}
	bt.pager.FreePage(pid)
}

// pathToLeaf returns the page IDs from root to the leaf containing key.
func (bt *BTree) pathToLeaf(key []byte, path []PageID) ([]PageID, error) {
	pageID := bt.root
	for {
		path = append(path, pageID)
		buf, err := bt.pager.ReadPage(pageID)
		if err != nil {
			return nil, err
		}
		bp := WrapBTreePage(buf)
		if bp.IsLeaf() {
			bt.pager.UnpinPage(pageID)
			return path, nil
		}
		child := bp.SearchInternal(key)
		bt.pager.UnpinPage(pageID)
		pageID = child
	}
}

// ── Count ─────────────────────────────────────────────────────────────────

// Count returns the total number of key-value pairs in the tree.
func (bt *BTree) Count() (int, error) {
	// Find leftmost leaf.
	pageID := bt.root
	for {
		buf, err := bt.pager.ReadPage(pageID)
		if err != nil {
			return 0, err
		}
		bp := WrapBTreePage(buf)
		if bp.IsLeaf() {
			bt.pager.UnpinPage(pageID)
			break
		}
		// Go to leftmost child.
		if bp.slotCount() > 0 {
			child := bp.GetInternalEntry(0).ChildID
			bt.pager.UnpinPage(pageID)
			pageID = child
		} else {
			child := bp.RightChild()
			bt.pager.UnpinPage(pageID)
			pageID = child
		}
	}

	// Walk the leaf chain.
	count := 0
	for pageID != InvalidPageID {
		buf, err := bt.pager.ReadPage(pageID)
		if err != nil {
			return 0, err
		}
		bp := WrapBTreePage(buf)
		count += bp.KeyCount()
		next := bp.NextLeaf()
		bt.pager.UnpinPage(pageID)
		pageID = next
	}
	return count, nil
}
