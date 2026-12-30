package storage

// A self-implemented skip list keyed by the same canonical, type-tagged
// []byte encoding secondary indexes already use (see appendCanonicalIndexValue
// in secondary_index.go), compared with bytes.Compare -- identical ordering
// semantics to the sorted []IndexEntry slice this is meant to replace as the
// live insert/lookup/delete structure behind SecondaryIndex.
//
// Why a skip list and not a plain binary search tree: table row IDs are
// commonly inserted in ascending order (auto-incrementing primary keys,
// append-only ingestion), which degrades an unbalanced BST to a linked list --
// O(n) per insert, exactly the problem this is meant to fix. A randomized
// skip list's level assignment does not depend on insertion order, so it stays
// O(log n) expected-case regardless of whether keys arrive sorted, reverse
// sorted or random.
//
// Threading: SkipList has no internal locking. Table mutations require the
// database content write lock; SecondaryIndex.mu guards representation changes.
// Direct SkipList callers must serialize reads and mutations themselves.

import (
	"bytes"
	"math/bits"
	"math/rand/v2"
	"slices"
	"sort"
	"sync/atomic"
)

// At p=0.5, 32 levels leaves headroom for hundreds of millions of keys.
const skipListMaxLevel = 32

// skipListNode is one key's entry. RowIDs is kept sorted and deduplicated,
// matching insertSecondaryIndexRowID/removeSecondaryIndexRowID's existing
// exact semantics (see Insert/Remove below).
type skipListNode struct {
	key     []byte
	rowIDs  []int
	forward []*skipListNode
}

const packedSkipListLevels = 2

// A new key usually has one posting and a short tower. Keep both slice
// backings in its node allocation, without enlarging other nodes.
type packedSkipListNode struct {
	node    skipListNode
	rowID   [1]int
	forward [packedSkipListLevels]*skipListNode
}

func newSinglePostingNode(key []byte, rowID, height int) *skipListNode {
	if height <= packedSkipListLevels {
		packed := &packedSkipListNode{rowID: [1]int{rowID}}
		packed.node = skipListNode{
			key:     append([]byte(nil), key...),
			rowIDs:  packed.rowID[:],
			forward: packed.forward[:height:height],
		}
		return &packed.node
	}
	return &skipListNode{
		key:     append([]byte(nil), key...),
		rowIDs:  []int{rowID},
		forward: make([]*skipListNode, height),
	}
}

// Numeric builds allocate neighboring nodes together. An unlinked tower
// must not keep later blocks reachable through its shared backing array.
func (node *skipListNode) detach() {
	clear(node.forward)
	*node = skipListNode{}
}

// SkipList maps a canonically-encoded []byte key to a sorted []int of row
// IDs, ordered by bytes.Compare. It is the runtime-only counterpart to the
// GOB-persisted []IndexEntry slice: same ordering, same key/value shape, but
// O(log n) expected-case insert/lookup/delete instead of the slice's O(n)
// insert.
type SkipList struct {
	head   *skipListNode
	level  int // number of levels currently in use, always >= 1
	length int // number of distinct keys
	// Nonzero only when every key is a pair of the same numeric types.
	pairTags [2]byte
	// Bands reference this list's nodes and see posting edits directly.
	bands []numericBand
	// journal lists the mutations applied since startJournal, so that a second
	// list that was equal at that point can be brought up to date instead of
	// being rebuilt (see index_twin.go). journaling is false when no journal
	// is wanted or the journal outgrew skipListJournalMax and was abandoned.
	journal    []skipListOp
	journaling bool
	// mutations detects Insert/Remove activity when validating returned twins.
	mutations uint64
	// sharers counts the other indexes that reference this list read-only (see
	// SecondaryIndex.borrow). It only ever errs high: an index that is dropped
	// without copying the list never gives its share back.
	sharers atomic.Int32
}

// skipListOp is one journalled mutation. key aliases a node's key, which is
// never written after the node is created.
type skipListOp struct {
	key    []byte
	rowID  int
	remove bool
}

// skipListJournalMax bounds a journal. A writer that changes more entries than
// this simply loses the twin, which then costs one ordinary copy.
const skipListJournalMax = 4096

func (s *SkipList) startJournal() {
	s.journal = nil
	s.journaling = true
}

func (s *SkipList) stopJournal() {
	s.journal = nil
	s.journaling = false
}

func (s *SkipList) record(key []byte, rowID int, remove bool) {
	if len(s.journal) >= skipListJournalMax {
		s.stopJournal()
		return
	}
	s.journal = append(s.journal, skipListOp{key: key, rowID: rowID, remove: remove})
}

// replayJournalOnto applies every mutation journalled on s to dst, which must
// have been equal to s when the journal was started. It reports false, leaving
// dst untouched, when s has no complete journal.
func (s *SkipList) replayJournalOnto(dst *SkipList) bool {
	if !s.journaling || dst == s {
		return false
	}
	for _, op := range s.journal {
		if op.remove {
			dst.Remove(op.key, op.rowID)
		} else {
			dst.Insert(op.key, op.rowID)
		}
	}
	return true
}

// NewSkipList returns an empty skip list ready for use.
func NewSkipList() *SkipList {
	return &SkipList{
		head:  &skipListNode{forward: make([]*skipListNode, skipListMaxLevel)},
		level: 1,
	}
}

// newSkipListFromEntries links towers in key order without seeking again
// for each posting. A non-increasing key falls back to ordinary insertion
// for the rest of the input, preserving duplicate and legacy entry behavior.
func newSkipListFromEntries(entries []IndexEntry) *SkipList {
	list := NewSkipList()
	if len(entries) == 0 {
		return list
	}
	var last [skipListMaxLevel]*skipListNode
	for i := range last {
		last[i] = list.head
	}
	for i, entry := range entries {
		if len(entry.RowIDs) == 0 {
			continue
		}
		if list.length > 0 && bytes.Compare(last[0].key, entry.Key) >= 0 {
			for _, remaining := range entries[i:] {
				for _, rowID := range remaining.RowIDs {
					list.Insert(remaining.Key, rowID)
				}
			}
			break
		}
		height := randomSkipListLevel()
		var node *skipListNode
		if len(entry.RowIDs) == 1 {
			node = newSinglePostingNode(entry.Key, entry.RowIDs[0], height)
		} else {
			rowIDs := slices.Clone(entry.RowIDs)
			slices.Sort(rowIDs)
			rowIDs = slices.Compact(rowIDs)
			node = &skipListNode{
				key:     append([]byte(nil), entry.Key...),
				rowIDs:  rowIDs,
				forward: make([]*skipListNode, height),
			}
		}
		list.appendBuildNode(&last, node, len(entry.RowIDs))
	}
	list.buildNumericBands()
	return list
}

// appendBuildNode links a new last key using the current tails at each level.
// It is only used to populate a private skip list before publishing it.
func (s *SkipList) appendBuildNode(last *[skipListMaxLevel]*skipListNode, node *skipListNode, postings int) {
	for level := range node.forward {
		last[level].forward[level] = node
		last[level] = node
	}
	s.level = max(s.level, len(node.forward))
	s.observePairKey(node.key)
	s.length++
	s.mutations += uint64(postings)
}

// Each trailing zero is another successful coin flip for a taller tower.
func randomSkipListLevel() int {
	return min(1+bits.TrailingZeros32(rand.Uint32()), skipListMaxLevel)
}

// Len returns the number of distinct keys currently stored.
func (s *SkipList) Len() int {
	return s.length
}

// insertRowIDSorted inserts rowID into a sorted, deduplicated []int slice in
// place, matching insertSecondaryIndexRowID's existing exact row-ID
// insertion semantics (secondary_index.go): a rowID already present is a
// no-op, so re-inserting a duplicate (as an already-checked unique index
// might via a caller retry) does not create a second copy.
func insertRowIDSorted(rowIDs []int, rowID int) []int {
	// Bulk builds and ordinary INSERT assign increasing row IDs. Appending
	// avoids a binary search for every posting of a frequent key. UPDATE can
	// move an older row into this key, so retain sorted insertion below.
	if len(rowIDs) == 0 || rowID > rowIDs[len(rowIDs)-1] {
		return append(rowIDs, rowID)
	}
	pos := sort.SearchInts(rowIDs, rowID)
	if pos < len(rowIDs) && rowIDs[pos] == rowID {
		return rowIDs
	}
	rowIDs = append(rowIDs, 0)
	copy(rowIDs[pos+1:], rowIDs[pos:])
	rowIDs[pos] = rowID
	return rowIDs
}

// removeRowIDSorted removes rowID from a sorted []int slice in place if
// present. It reports whether a removal happened, matching
// removeSecondaryIndexRowID's existing exact semantics: removing a rowID
// that is not present is a safe no-op.
func removeRowIDSorted(rowIDs []int, rowID int) ([]int, bool) {
	pos := sort.SearchInts(rowIDs, rowID)
	if pos == len(rowIDs) || rowIDs[pos] != rowID {
		return rowIDs, false
	}
	rowIDs = append(rowIDs[:pos], rowIDs[pos+1:]...)
	return rowIDs, true
}

// Insert adds rowID under key. If key does not exist yet, a new entry is
// created holding just rowID. If key already exists, rowID is merged into
// its existing RowIDs via insertRowIDSorted -- the same sorted-insert-with-
// dedup behavior insertSecondaryIndexRowID already applies for both unique
// and non-unique indexes (a unique index's uniqueness is enforced earlier,
// by CheckSecondaryIndexConstraints; by the time Insert is called the value
// being appended is already known-valid, exactly as today).
func (s *SkipList) Insert(key []byte, rowID int) {
	s.insert(key, rowID, false)
	if s.length == 4*numericBandSize && len(s.bands) == 0 {
		s.buildNumericBands()
	}
}

// insert reports whether the row was accepted. A unique build can reject an
// existing key at the insertion position without a separate lookup.
func (s *SkipList) insert(key []byte, rowID int, unique bool) bool {
	var update [skipListMaxLevel]*skipListNode
	x := s.head
	for i := s.level - 1; i >= 0; i-- {
		for x.forward[i] != nil && bytes.Compare(x.forward[i].key, key) < 0 {
			x = x.forward[i]
		}
		update[i] = x
	}
	next := x.forward[0]
	if next != nil && bytes.Equal(next.key, key) {
		if unique {
			return false
		}
		next.rowIDs = insertRowIDSorted(next.rowIDs, rowID)
		s.mutations++
		if s.journaling {
			s.record(next.key, rowID, false)
		}
		return true
	}

	newLevel := randomSkipListLevel()
	if newLevel > s.level {
		for i := s.level; i < newLevel; i++ {
			update[i] = s.head
		}
		s.level = newLevel
	}

	node := newSinglePostingNode(key, rowID, newLevel)
	for i := 0; i < newLevel; i++ {
		node.forward[i] = update[i].forward[i]
		update[i].forward[i] = node
	}
	s.observePairKey(node.key)
	if len(s.bands) != 0 {
		s.insertBandNode(node)
	}
	s.length++
	s.mutations++
	if s.journaling {
		s.record(node.key, rowID, false)
	}
	return true
}

// Remove removes rowID from key's RowIDs. If RowIDs becomes empty the whole
// key entry is removed. Removing a rowID from a key that does not exist, or
// a rowID that is not present under an existing key, is a safe no-op that
// reports removed=false -- matching removeSecondaryIndexRowID's existing
// exact semantics.
func (s *SkipList) Remove(key []byte, rowID int) (removed bool) {
	var update [skipListMaxLevel]*skipListNode
	x := s.head
	for i := s.level - 1; i >= 0; i-- {
		for x.forward[i] != nil && bytes.Compare(x.forward[i].key, key) < 0 {
			x = x.forward[i]
		}
		update[i] = x
	}
	target := x.forward[0]
	if target == nil || !bytes.Equal(target.key, key) {
		return false
	}

	rowIDs, ok := removeRowIDSorted(target.rowIDs, rowID)
	if !ok {
		return false
	}
	s.mutations++
	if s.journaling {
		s.record(target.key, rowID, true)
	}
	if len(rowIDs) > 0 {
		target.rowIDs = rowIDs
		return true
	}

	// RowIDs is now empty: unlink the node at every level it participates in.
	for i := 0; i < s.level; i++ {
		if update[i].forward[i] != target {
			break
		}
		update[i].forward[i] = target.forward[i]
	}
	for s.level > 1 && s.head.forward[s.level-1] == nil {
		s.level--
	}
	if len(s.bands) != 0 {
		s.removeBandNode(target)
	}
	target.detach()
	s.length--
	return true
}

// Get performs a point lookup, returning the RowIDs slice for key. The
// returned slice aliases the skip list's internal storage and must be
// treated as read-only by the caller -- it remains valid only until the
// next mutation, mirroring the existing aliasing contract documented on
// SecondaryIndex.lookup/LookupSecondaryIndexPoint in secondary_index.go.
func (s *SkipList) Get(key []byte) (rowIDs []int, found bool) {
	x := s.head
	// A successor that sorts after key can appear again at lower levels.
	// Compare it only once, and return a match at the first level that sees it.
	var upper *skipListNode
	for i := s.level - 1; i >= 0; i-- {
		for next := x.forward[i]; next != nil && next != upper; next = x.forward[i] {
			cmp := bytes.Compare(next.key, key)
			if cmp == 0 {
				return next.rowIDs, true
			}
			if cmp > 0 {
				upper = next
				break
			}
			x = next
		}
	}
	return nil, false
}

// seekGE returns the first node whose key is >= key, or nil if none exists.
// An empty/nil key seeks to the very first node, i.e. the start of the list.
func (s *SkipList) seekGE(key []byte) *skipListNode {
	x := s.head
	for i := s.level - 1; i >= 0; i-- {
		for x.forward[i] != nil && bytes.Compare(x.forward[i].key, key) < 0 {
			x = x.forward[i]
		}
	}
	return x.forward[0]
}

// All returns every entry in ascending key order, as freshly allocated
// IndexEntry values -- independent copies, safe to hand to a GOB encoder or
// otherwise retain past the next skip-list mutation. This is what
// materializes the persisted Entries []IndexEntry slice from the live skip
// list at a persistence boundary (checkpoint/SaveTable).
func (s *SkipList) All() []IndexEntry {
	out := make([]IndexEntry, 0, s.length)
	for x := s.head.forward[0]; x != nil; x = x.forward[0] {
		out = append(out, IndexEntry{Key: x.key, RowIDs: x.rowIDs})
	}
	copyIndexEntries(out, out)
	return out
}

// Clone returns a deep, independent copy of the skip list: same keys, same
// RowIDs, same tower heights, but entirely separate nodes -- mutating the
// clone never affects the original, or vice versa.
//
// This is O(n), not O(n log n): rather than re-inserting every key (which
// would draw a new height and perform a fresh search per key), it walks the
// original once in ascending order while keeping a "last node seen at each
// level" cursor, exactly as Insert's own update[] array would look after
// seeking to the end of the list. Reusing each source node's existing
// height (rather than drawing a new random one) means no search is needed
// at all: the next node at level i is simply linked after whatever node
// last occupied level i.
func (s *SkipList) Clone() *SkipList {
	out := &SkipList{
		head:     &skipListNode{forward: make([]*skipListNode, skipListMaxLevel)},
		level:    s.level,
		length:   s.length,
		pairTags: s.pairTags,
	}
	last := make([]*skipListNode, skipListMaxLevel)
	for i := range last {
		last[i] = out.head
	}
	for x := s.head.forward[0]; x != nil; x = x.forward[0] {
		height := len(x.forward)
		var node *skipListNode
		if len(x.rowIDs) == 1 {
			node = newSinglePostingNode(x.key, x.rowIDs[0], height)
		} else {
			node = &skipListNode{
				key:     append([]byte(nil), x.key...),
				rowIDs:  append([]int(nil), x.rowIDs...),
				forward: make([]*skipListNode, height),
			}
		}
		for i := 0; i < height; i++ {
			last[i].forward[i] = node
			last[i] = node
		}
	}
	out.buildNumericBands()
	return out
}

// renumberAfterRemoval applies the row-position change of a DELETE to the list
// in place: removed holds the deleted positions, strictly ascending and in the
// numbering from before the statement. Every removed position disappears from the
// row ID runs, and every surviving position drops by the number of removed
// positions below it, which is exactly the renumbering of a table whose rows
// closed up. Keys whose run became empty are unlinked, so the list ends up equal
// to one rebuilt from the compacted table.
//
// It is one walk along level 0 and allocates nothing: runs are compacted in their
// own backing arrays (they are private to this list, see Clone) and unlinked
// nodes are skipped by the same "last node seen per level" relinking Clone uses.
// A caller that shares the list with another index must copy it first
// (SecondaryIndex.hydrateForWrite).
//
// The journal of the list is abandoned: replaying a renumbering as individual
// inserts and removals would cost more than the copy a twin saves.
func (s *SkipList) renumberAfterRemoval(removed []int) {
	if len(removed) == 0 {
		return
	}
	first := removed[0]
	var last [skipListMaxLevel]*skipListNode
	for i := range last {
		last[i] = s.head
	}
	// For sparse deletes a local edit costs at most one band's worth
	// of shifts per removed key. Batch larger changes by band.
	sparse := len(removed) <= len(s.bands)
	length := 0
	for x := s.head.forward[0]; x != nil; {
		next := x.forward[0]
		// Runs are ascending, so a node whose largest position is below the first
		// removed one is untouched: it keeps its place and its numbers.
		if n := len(x.rowIDs); n == 0 || x.rowIDs[n-1] >= first {
			x.rowIDs = renumberRowIDsAfterRemoval(x.rowIDs, removed)
		}
		if len(x.rowIDs) > 0 {
			length++
			for i := range x.forward {
				if last[i].forward[i] != x {
					last[i].forward[i] = x
				}
				last[i] = x
			}
		} else {
			if sparse {
				s.removeBandNode(x)
			}
			x.detach()
		}
		x = next
	}
	for i := range last {
		if last[i].forward[i] != nil {
			last[i].forward[i] = nil
		}
	}
	for s.level > 1 && s.head.forward[s.level-1] == nil {
		s.level--
	}
	if !sparse && len(s.bands) != 0 && length != s.length {
		// Compact each band once even if a DELETE unlinks many keys.
		for i := range s.bands {
			b := &s.bands[i]
			kept := 0
			for j, node := range b.nodes {
				if len(node.rowIDs) != 0 {
					b.nodes[kept], b.y[kept] = node, b.y[j]
					kept++
				}
			}
			clear(b.nodes[kept:])
			b.nodes, b.y = b.nodes[:kept], b.y[:kept]
		}
		s.bands = slices.DeleteFunc(s.bands, func(b numericBand) bool { return len(b.nodes) == 0 })
	}
	s.length = length
	s.mutations++
	s.stopJournal()
}

// renumberRowIDsAfterRemoval compacts the ascending run ids in place: positions
// in removed (strictly ascending) are dropped and every other position is reduced
// by the number of removed positions below it. It returns the shortened run.
func renumberRowIDsAfterRemoval(ids, removed []int) []int {
	out, pos := 0, 0
	for _, id := range ids {
		// pos is the number of removed positions below id. The run ascends, so it
		// only ever moves forward; a binary search keeps a sparse run cheap when
		// many positions were removed in between.
		if pos < len(removed) && removed[pos] < id {
			pos += sort.SearchInts(removed[pos:], id)
		}
		if pos < len(removed) && removed[pos] == id {
			continue
		}
		ids[out] = id - pos
		out++
	}
	return ids[:out]
}

// Range walks entries in ascending key order starting at the first key >=
// startKey (an empty/nil startKey starts at the very first entry), calling
// fn for each one. fn's key and rowIDs alias internal storage exactly like
// Get's return value -- read-only, valid only until the next mutation.
// Range stops as soon as fn returns false, letting a caller implement
// equality (stop after the first non-matching key), prefix (stop once
// bytes.HasPrefix fails) and bounded-range (stop once past the upper bound)
// seeks the same way secondary_index_range.go's slice-based walk already
// does, without Range needing to know which shape is in play.
func (s *SkipList) Range(startKey []byte, fn func(key []byte, rowIDs []int) bool) {
	var x *skipListNode
	if len(startKey) == 0 {
		x = s.head.forward[0]
	} else {
		x = s.seekGE(startKey)
	}
	for x != nil {
		if !fn(x.key, x.rowIDs) {
			return
		}
		x = x.forward[0]
	}
}

// rangeBefore visits keys strictly below end in descending order. Keep the
// predecessor at each level on the reader's stack, so a reverse scan needs
// neither a back pointer per key nor a new seek from head for each result.
func (s *SkipList) rangeBefore(end []byte, visit func([]byte, []int) bool) {
	var path [skipListMaxLevel + 1]*skipListNode
	x := s.head
	path[s.level] = x
	for level := s.level - 1; level >= 0; level-- {
		for x.forward[level] != nil && bytes.Compare(x.forward[level].key, end) < 0 {
			x = x.forward[level]
		}
		path[level] = x
	}
	for path[0] != s.head {
		current := path[0]
		if !visit(current.key, current.rowIDs) {
			return
		}
		// Only levels in this tower have changed. The next higher level
		// still points to a predecessor strictly before current.
		height := len(current.forward)
		x = path[height]
		for level := height - 1; level >= 0; level-- {
			for x.forward[level] != current {
				x = x.forward[level]
			}
			path[level] = x
		}
	}
}
