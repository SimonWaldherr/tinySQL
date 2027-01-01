package storage

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/SimonWaldherr/tinySQL/internal/storage/pager"
)

// IndexEntry is one canonical composite key and the table row positions that
// match it. Entries are sorted by Key, making equality and prefix seeks a
// binary-search operation rather than a table scan.
type IndexEntry struct {
	Key    []byte
	RowIDs []int
}

// SecondaryIndex is a materialized, persistent secondary index. It is kept
// alongside table rows so GOB snapshots, disk and hybrid backends preserve the
// index itself, not merely CREATE INDEX catalog metadata.
//
// Entries is the sorted, backward-compatible GOB/JSON representation. Before
// the runtime skip list (fast) exists, reads binary-search Entries or the
// immutable packed integer keys created by a bulk build.
// Mutations hydrate fast lazily. Once fast exists, Entries
// may be stale and only materialize may refresh it at a persistence boundary.
// The cold-read optimization adds no file-format change.
//
// mu protects hydration, materialization and choosing the authoritative
// lookup representation. Table mutations still require the caller's DB content
// write lock; concurrent readers hold its read lock.
type SecondaryIndex struct {
	Filter    IndexFilter
	Predicate string
	compiled  atomic.Pointer[IndexPredicate]
	Name      string
	Columns   []string
	Unique    bool
	Entries   []IndexEntry

	mu     sync.RWMutex
	fast   *SkipList
	packed *packedIntegerIndex
	// shared is set on both ends when fast is also referenced by another index
	// (see borrow). A shared skip list is read-only: whoever mutates first
	// replaces it with a private copy (hydrateForWrite), so a copy of a table
	// costs nothing until one of the two sides actually changes the index.
	shared bool
	// twin is a second skip list kept one journal replay away from fast, and
	// origin names the list a transaction's copy of this index started from.
	// See index_twin.go.
	twin     *skipListTwin
	origin   *indexOrigin
	returned atomic.Pointer[returnedList]
}

// hydrate builds the mutable structure from persisted Entries.
// Reads avoid hydration while fast is nil.
func (idx *SecondaryIndex) hydrate() *SkipList {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.fast == nil {
		idx.fast = idx.mutableCopy()
		idx.packed = nil
	}
	return idx.fast
}

// hydrateForWrite is hydrate for a caller that is about to mutate the returned
// skip list: a list this index shares with another (see borrow) is copied first,
// so the mutation cannot reach the other index.
func (idx *SecondaryIndex) hydrateForWrite() *SkipList {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.fast == nil {
		idx.fast = idx.mutableCopy()
		idx.packed = nil
		// The mutable list owns its keys. Drop the now stale build image.
		idx.Entries = nil
	} else if idx.shared {
		base := idx.fast
		// Every other index that referenced the list has since taken its own
		// copy: it is private again and needs none.
		if base.sharers.Load() > 0 {
			idx.fast = base.Clone()
			base.sharers.Add(-1)
		}
		idx.shared = false
		if o := idx.origin; o != nil && o.base == base && o.own == nil && idx.fast != base {
			idx.fast.startJournal()
			o.own = idx.fast
		}
	}
	return idx.fast
}

// materialize rebuilds Entries from the live skip list in ascending key
// order -- a single O(n) traversal via SkipList.All. It must be called only
// at a persistence boundary, immediately before this index is GOB- or
// JSON-encoded or before its Entries feed the paged-index backend's B+Tree
// writer -- never on every mutation, or it reintroduces the O(n)-per-insert
// cost this package exists to remove.
//
// Packed keys also need expansion at this boundary.
func (idx *SecondaryIndex) materialize() {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.fast != nil {
		idx.Entries = idx.fast.All()
	} else if idx.packed != nil {
		idx.Entries = idx.copyColdEntries()
		idx.packed = nil
	}
}

// clone returns a deep, independent copy of idx for an MVCC/rollback
// snapshot: a structural clone of the live skip list when one exists (cheap
// relative to a full materialize, and exactly the O(n) cost cloning this
// index already had before fast existed), or a deep copy of Entries when
// nothing has touched this index since it was loaded. It deliberately never
// touches Entries' live value or forces a skip-list walk into Entries, so
// calling this from the per-statement rollback-snapshot hot path cannot
// reintroduce the O(n)-materialize-per-mutation cost fast exists to avoid.
func (idx *SecondaryIndex) clone() *SecondaryIndex {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	out := &SecondaryIndex{Name: idx.Name, Columns: append([]string(nil), idx.Columns...), Filter: idx.Filter, Predicate: idx.Predicate, Unique: idx.Unique}
	if idx.fast != nil {
		out.fast = idx.fast.Clone()
		return out
	}
	out.packed = idx.packed
	out.Entries = cloneIndexEntries(idx.Entries)
	return out
}

// borrow returns an index that shares idx's skip list instead of copying it.
// Both indexes treat the list as read-only from now on and copy it on their
// first write (hydrateForWrite), which is why this is safe for a source that
// goes on to be modified. Immutable packed arrays can be shared directly.
// Mutable exported Entries require a deep copy.
func (idx *SecondaryIndex) borrow() *SecondaryIndex {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.fast == nil {
		return &SecondaryIndex{
			Name:    idx.Name,
			Columns: append([]string(nil), idx.Columns...),
			Filter:  idx.Filter, Predicate: idx.Predicate,
			Unique:  idx.Unique,
			Entries: cloneIndexEntries(idx.Entries),
			packed:  idx.packed,
		}
	}
	if list := idx.takeTwin(); list != nil {
		list.startJournal()
		return &SecondaryIndex{
			Name:    idx.Name,
			Columns: append([]string(nil), idx.Columns...),
			Filter:  idx.Filter, Predicate: idx.Predicate,
			Unique: idx.Unique,
			fast:   list,
			origin: &indexOrigin{base: idx.fast, own: list, lender: idx, baseMutations: idx.fast.mutations},
		}
	}
	idx.shared = true
	idx.fast.sharers.Add(1)
	return &SecondaryIndex{
		Name:    idx.Name,
		Columns: append([]string(nil), idx.Columns...),
		Filter:  idx.Filter, Predicate: idx.Predicate,
		Unique: idx.Unique,
		fast:   idx.fast,
		shared: true,
		origin: &indexOrigin{base: idx.fast},
	}
}

// Len reports the authoritative distinct-key count without rebuilding the index.
func (idx *SecondaryIndex) Len() int {
	if idx == nil {
		return 0
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if idx.fast == nil {
		return idx.coldLen()
	}
	return idx.fast.Len()
}

// visitRange seeks into the authoritative representation. The visitor is told
// whether row IDs in each posting are known to be sorted. The cold path keeps
// its representation stable while the callback runs; callbacks must not mutate
// or re-enter the index. Callers still hold the DB content lock, as with lookup.
func (idx *SecondaryIndex) visitRange(start []byte, visit func([]byte, []int, bool) bool) {
	idx.mu.RLock()
	fast := idx.fast
	if fast != nil {
		idx.mu.RUnlock()
		fast.Range(start, func(key []byte, rowIDs []int) bool { return visit(key, rowIDs, true) })
		return
	}
	defer idx.mu.RUnlock()
	pos, _ := idx.coldSearch(start)
	scratch := idx.coldKeyBuffer()
	for ; pos < idx.coldLen(); pos++ {
		entry := idx.coldEntry(pos, scratch)
		if !visit(entry.Key, entry.RowIDs, false) {
			return
		}
	}
}

// CreateSecondaryIndex builds an index over both existing and future table
// rows. Names are case-insensitive, matching SQL identifiers.
func (t *Table) CreateSecondaryIndex(name string, columns []string, unique bool) error {
	return t.CreateFilteredIndex(name, columns, unique, IndexAll, "")
}

// IndexFilter is stored alongside the keys across snapshots and transaction copies.
type IndexFilter uint8

const (
	IndexAll IndexFilter = iota
	IndexNotNull
	IndexNonEmpty
	IndexExpression
)

func (filter IndexFilter) Includes(v any) bool {
	return filter == IndexAll || (v != nil && (filter == IndexNotNull || filter == IndexNonEmpty && v != ""))
}

func (t *Table) CreateFilteredIndex(name string, columns []string, unique bool, filter IndexFilter, predicate string) error {
	if len(columns) == 0 {
		return fmt.Errorf("index %q has no columns", name)
	}
	if t.Indexes == nil {
		t.Indexes = make(map[string]*SecondaryIndex)
	}
	key := strings.ToLower(name)
	if _, exists := t.Indexes[key]; exists {
		return fmt.Errorf("index %q already exists", name)
	}
	positions := make([]int, len(columns))
	for i, col := range columns {
		pos, err := t.ColIndex(col)
		if err != nil {
			return err
		}
		positions[i] = pos
	}
	idx := &SecondaryIndex{Name: name, Columns: append([]string(nil), columns...), Unique: unique, Filter: filter, Predicate: predicate}
	var err error
	if filter == IndexAll && unique && len(positions) >= 3 && len(t.Rows) >= 4096 {
		idx.packed, err = t.buildIntegerEntries(idx, positions)
	}
	if idx.packed == nil && err == nil {
		idx.fast, err = t.buildSecondaryIndexAt(idx, positions)
	}
	if err != nil {
		return err
	}
	// Publish only the successfully built index; existing indexes are untouched.
	t.Indexes[key] = idx
	return nil
}

// DropSecondaryIndex removes the materialized structure from the table.
func (t *Table) DropSecondaryIndex(name string) bool {
	if t.Indexes == nil {
		return false
	}
	key := strings.ToLower(name)
	if _, ok := t.Indexes[key]; !ok {
		return false
	}
	delete(t.Indexes, key)
	return true
}

// CheckSecondaryIndexConstraints rejects a duplicate before a new row is
// appended. skipRow is used by UPDATE to ignore a row's current key.
func (t *Table) CheckSecondaryIndexConstraints(row []any, skipRow int) error {
	for _, idx := range t.Indexes {
		if !idx.Unique {
			continue
		}
		var scratch [128]byte
		key, err := t.secondaryKey(scratch[:0], idx, row, true)
		if key == nil && err == nil {
			continue
		}
		if err != nil {
			return fmt.Errorf("index %q: %w", idx.Name, err)
		}
		for _, existing := range idx.lookup(key) {
			if existing != skipRow {
				return UniqueIndexViolation(fmt.Sprintf("unique index %q: duplicate key (%s.%s)", idx.Name, t.Name, strings.Join(idx.Columns, ", "+t.Name+".")))
			}
		}
	}
	return nil
}

// RebuildSecondaryIndexes rebuilds every materialized index from table rows.
// It is called after DML, during recovery and before persistence boundaries so
// index/table versions cannot diverge across snapshots or WAL replay.
//
// The rebuild targets fast directly via bulk insert rather than going through
// the old build-a-map-then-sort-into-Entries path: it produces an equivalent
// end state (same keys, same RowIDs, same uniqueness enforcement) while
// leaving Entries to be derived from fast by materialize only when this
// index is actually persisted.
func (t *Table) RebuildSecondaryIndexes() error {
	for _, idx := range t.Indexes {
		fast, err := t.buildSecondaryIndex(idx)
		if err != nil {
			return err
		}
		idx.mu.Lock()
		idx.packed = nil
		idx.fast = fast
		idx.shared = false
		idx.Entries = nil
		idx.mu.Unlock()
	}
	return nil
}

// InsertSecondaryIndexRow adds one appended table row to every materialized
// secondary index. It avoids rebuilding unaffected keys after every INSERT.
// Call it only after the row has been appended to t.Rows and constraints have
// been checked.
//
// names is the table's index names in sorted order (see SortedIndexNames).
// The caller computes it once per statement, since the index set never
// changes mid-statement, instead of paying a rebuild-from-map-plus-sort on
// every single row of a multi-row INSERT.
func (t *Table) InsertSecondaryIndexRow(rowID int, row []any, names []string) error {
	for _, name := range names {
		index := t.Indexes[name]
		var scratch [128]byte
		key, err := t.secondaryKey(scratch[:0], index, row, false)
		if key == nil && err == nil {
			continue
		}
		if err != nil {
			return fmt.Errorf("index %q: %w", index.Name, err)
		}
		index.hydrateForWrite().Insert(key, rowID)
	}
	return nil
}

// UpdateSecondaryIndexRow moves one stable row position between composite
// keys. Row positions do not change during UPDATE, so this is O(indexes ·
// log(keys)) instead of rescanning the table.
//
// names is the table's index names in sorted order (see SortedIndexNames),
// computed once per statement by the caller. Without it this rebuilt and
// sorted the same name list from t.Indexes twice per row -- once for the
// before key, once for the after key -- even though the index set is
// identical for both and does not change mid-statement.
func (t *Table) UpdateSecondaryIndexRow(rowID int, before, after []any, names []string) error {
	for _, name := range names {
		index := t.Indexes[name]
		var beforeScratch, afterScratch [128]byte
		beforeKey, err := t.secondaryKey(beforeScratch[:0], index, before, false)
		if err != nil {
			return fmt.Errorf("index %q: %w", index.Name, err)
		}
		afterKey, err := t.secondaryKey(afterScratch[:0], index, after, false)
		if err != nil {
			return fmt.Errorf("index %q: %w", index.Name, err)
		}
		if bytes.Equal(beforeKey, afterKey) {
			continue
		}
		fast := index.hydrateForWrite()
		if beforeKey != nil {
			fast.Remove(beforeKey, rowID)
		}
		if afterKey != nil {
			fast.Insert(afterKey, rowID)
		}
	}
	return nil
}

// ReindexSecondaryIndexRows applies the old-to-new row-position mapping made
// by DELETE. Keys stay the same and are not recomputed; only RowIDs belonging
// to removed rows disappear, and surviving RowIDs are renumbered. This is
// deliberately named "reindex" rather than "rebuild": it preserves the
// materialized key structures instead of recomputing keys from row data.
//
// Every key is visited regardless of backing structure (there is no reverse
// rowID-to-key index to consult instead), so this rebuilds fast wholesale via
// one ascending walk of the old list -- the same O(total entries + total
// RowIDs) cost ReindexSecondaryIndexRows already had before fast existed.
func (t *Table) ReindexSecondaryIndexRows(oldToNew map[int]int) {
	for _, index := range t.Indexes {
		old := index.hydrate().All()
		rebuilt := NewSkipList()
		for _, entry := range old {
			for _, oldID := range entry.RowIDs {
				if newID, ok := oldToNew[oldID]; ok {
					rebuilt.Insert(entry.Key, newID)
				}
			}
		}
		index.fast = rebuilt
		index.shared = false
	}
}

// RenumberSecondaryIndexRowsAfterRemoval is ReindexSecondaryIndexRows for a
// DELETE that knows exactly which rows it removed: removed lists their positions,
// strictly ascending, in the numbering from before the statement, and the caller
// has already compacted t.Rows. Instead of an old-to-new map over every row and a
// rebuilt skip list per index, each index is renumbered in place (one walk, no
// allocation, see SkipList.renumberAfterRemoval), so the cost no longer includes
// a map entry and a skip-list node per row of the table.
//
// A list shared with another index (a transaction's copy of the table) is copied
// first, like for every other write (hydrateForWrite), and any twin or returned
// list parked for the index is forgotten: they equal the list as it was before.
//
// It reports false, having changed nothing, when removed is not a strictly
// ascending list of non-negative positions below the row count from before the
// statement (len(t.Rows) + len(removed)); the caller then falls back to
// RebuildSecondaryIndexes.
func (t *Table) RenumberSecondaryIndexRowsAfterRemoval(removed []int) bool {
	for i, pos := range removed {
		if pos < 0 || i > 0 && pos <= removed[i-1] {
			return false
		}
	}
	if len(removed) == 0 {
		return true
	}
	// A position that was never a row (a stale list, or one counted after the
	// statement) would shift the survivors wrongly.
	if removed[len(removed)-1] >= len(t.Rows)+len(removed) {
		return false
	}
	for _, index := range t.Indexes {
		if index == nil {
			continue
		}
		index.hydrateForWrite().renumberAfterRemoval(removed)
		index.mu.Lock()
		index.twin = nil
		index.returned.Store(nil)
		index.mu.Unlock()
	}
	return true
}

// DeleteSecondaryIndexRow removes one stable row position and shifts every
// later RowID down by one. Point DELETE uses this to avoid allocating an
// old-to-new map proportional to the whole table.
//
// Like ReindexSecondaryIndexRows, every key must be visited, so this rebuilds
// fast wholesale via one ascending walk rather than trying to patch it in
// place.
func (t *Table) DeleteSecondaryIndexRow(rowID int) {
	for _, index := range t.Indexes {
		old := index.hydrate().All()
		rebuilt := NewSkipList()
		for _, entry := range old {
			for _, oldID := range entry.RowIDs {
				switch {
				case oldID < rowID:
					rebuilt.Insert(entry.Key, oldID)
				case oldID > rowID:
					rebuilt.Insert(entry.Key, oldID-1)
				}
			}
		}
		index.fast = rebuilt
		index.shared = false
	}
}

// SwapRemoveSecondaryIndexRow updates every materialized secondary index
// after a point DELETE removes deleteRowID via swap-and-pop: the caller
// moves its current last row (lastRowID, with values lastRow) into
// deleteRowID's slot and truncates, instead of shifting every subsequent
// row down by one. Only two row positions are affected, so this patches
// exactly those entries instead of rescanning the whole index the way
// ReindexSecondaryIndexRows (bulk shift) or DeleteSecondaryIndexRow (single
// shift-compact) do.
//
// deletedRow is the row being removed (its values before the swap).
// lastRow is the row that swap-and-pop relocates from lastRowID to
// deleteRowID; when deleteRowID == lastRowID the delete removed the table's
// last row and nothing moves. names is the table's index names in sorted
// order (see SortedIndexNames), computed once per statement by the caller.
func (t *Table) SwapRemoveSecondaryIndexRow(deleteRowID int, deletedRow []any, lastRowID int, lastRow []any, names []string) error {
	delUpdates, err := t.indexRowKeys(deletedRow, names)
	if err != nil {
		return err
	}
	if deleteRowID == lastRowID {
		for _, u := range delUpdates {
			u.index.hydrateForWrite().Remove(u.key, deleteRowID)
		}
		return nil
	}
	lastUpdates, err := t.indexRowKeys(lastRow, names)
	if err != nil {
		return err
	}
	for _, u := range delUpdates {
		u.index.hydrateForWrite().Remove(u.key, deleteRowID)
	}
	for _, lu := range lastUpdates {
		lu.index.hydrateForWrite().Remove(lu.key, lastRowID)
		lu.index.hydrateForWrite().Insert(lu.key, deleteRowID)
	}
	return nil
}

// ClearSecondaryIndexes removes all RowIDs while retaining CREATE INDEX
// metadata, as required after DELETE without a WHERE clause.
func (t *Table) ClearSecondaryIndexes() {
	for _, index := range t.Indexes {
		index.packed = nil
		index.fast = NewSkipList()
		index.shared = false
		index.Entries = nil
	}
}

type secondaryIndexRowKey struct {
	index *SecondaryIndex
	key   []byte
}

// SortedIndexNames returns this table's secondary index names (the same
// lower-cased keys used by t.Indexes) in sorted order, for callers that just
// want the list (e.g. tests). engine's INSERT/UPDATE hot paths deliberately
// do not call this: sort.Strings inside the function body keeps the
// compiler from inlining it, which forces the returned slice to escape to
// heap on every call. They instead inline the equivalent of this function
// (see rawIndexNames in internal/engine) and call sort.Strings themselves at
// the call site, which the compiler can prove non-escaping and keep on the
// stack -- one heap allocation saved per statement instead of per row.
func (t *Table) SortedIndexNames() []string {
	names := make([]string, 0, len(t.Indexes))
	for name := range t.Indexes {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (t *Table) indexRowKeys(row []any, names []string) ([]secondaryIndexRowKey, error) {
	updates := make([]secondaryIndexRowKey, 0, len(names))
	for _, name := range names {
		index := t.Indexes[name]
		key, err := t.secondaryKey(nil, index, row, false)
		if key == nil && err == nil {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("index %q: %w", index.Name, err)
		}
		updates = append(updates, secondaryIndexRowKey{index: index, key: key})
	}
	return updates, nil
}

// FindSecondaryIndex returns an index whose leading columns exactly match the
// requested equality predicates. The caller may provide a prefix shorter than
// the full composite index, enabling prefix seeks.
func (t *Table) FindSecondaryIndex(columns []string) *SecondaryIndex {
	if len(columns) == 0 {
		return nil
	}
	for _, idx := range t.Indexes {
		if idx.Filter != IndexAll || len(idx.Columns) < len(columns) {
			continue
		}
		match := true
		for i, col := range columns {
			if !strings.EqualFold(idx.Columns[i], col) {
				match = false
				break
			}
		}
		if match {
			return idx
		}
	}
	return nil
}

// LookupSecondaryIndexPrefix seeks to the first key >=
// the prefix, followed by a compact prefix walk. Returned row IDs are sorted
// in table order to preserve the observable order of a scan when a query has
// no ORDER BY clause.
func (t *Table) LookupSecondaryIndexPrefix(idx *SecondaryIndex, values []any) ([]int, error) {
	if idx == nil || len(values) == 0 || len(values) > len(idx.Columns) {
		return nil, nil
	}
	var scratch [128]byte
	key := canonicalIndexKeyInto(scratch[:0], values)
	var out []int
	idx.visitRange(key, func(entryKey []byte, rowIDs []int, _ bool) bool {
		if !bytes.HasPrefix(entryKey, key) {
			return false
		}
		out = append(out, rowIDs...)
		return true
	})
	sort.Ints(out)
	return out, nil
}

// LookupSecondaryIndexPoint returns the immutable RowID run for a complete
// composite key. Unlike a prefix seek it neither merges nor sorts entries:
// RebuildSecondaryIndexes appends RowIDs in table order, so the entry is
// already in the observable order of a table scan. The returned slice aliases
// the index and is read-only; it remains valid until the table is mutated.
//
// This is intentionally a separate API from LookupSecondaryIndexPrefix. A
// general caller may need an owned prefix result, while the engine's locked
// read path can safely avoid an allocation on every point lookup.
func (t *Table) LookupSecondaryIndexPoint(idx *SecondaryIndex, values []any) ([]int, error) {
	if idx == nil || len(values) != len(idx.Columns) {
		return nil, nil
	}
	// Numeric/geocell/category point keys comfortably fit in this stack buffer.
	// append grows to a private heap slice only for genuinely large text/BLOB
	// components, preserving correctness without charging normal seeks an alloc.
	var scratch [128]byte
	return idx.lookup(canonicalIndexKeyInto(scratch[:0], values)), nil
}

// LookupColdSecondaryIndexPoint seeks a complete key only while the sorted
// persisted entries are authoritative. A live index or missing key returns nil.
// The returned row IDs are read-only and remain valid until table mutation.
func (t *Table) LookupColdSecondaryIndexPoint(idx *SecondaryIndex, values []any) []int {
	if idx == nil || len(values) != len(idx.Columns) {
		return nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if idx.fast != nil {
		return nil
	}
	var scratch [128]byte
	return idx.lookupPersisted(canonicalIndexKeyInto(scratch[:0], values))
}

// lookupPersisted expects the caller to hold idx.mu and have checked idx.fast.
func (idx *SecondaryIndex) lookupPersisted(key []byte) []int {
	if i, found := idx.coldSearch(key); found {
		if p := idx.packed; p != nil {
			return p.ids[i : i+1 : i+1]
		}
		return idx.Entries[i].RowIDs
	}
	return nil
}

func (idx *SecondaryIndex) lookup(key []byte) []int {
	idx.mu.RLock()
	fast := idx.fast
	if fast == nil {
		// The persisted representation is already sorted. A cold point read
		// needs only binary search, not an O(n) skip-list reconstruction.
		rows := idx.lookupPersisted(key)
		idx.mu.RUnlock()
		return rows
	}
	idx.mu.RUnlock()
	rowIDs, _ := fast.Get(key)
	return rowIDs
}

func (t *Table) indexKey(columns []string, row []any) ([]byte, error) {
	return t.indexKeyInto(nil, columns, row)
}

func (t *Table) indexKeyInto(key []byte, columns []string, row []any) ([]byte, error) {
	return t.secondaryKey(key, &SecondaryIndex{Columns: columns}, row, false)
}

// An absent key means the row lies outside the predicate. NULL components
// participate in normal seeks but never conflict with a UNIQUE constraint.
func (t *Table) secondaryKey(key []byte, idx *SecondaryIndex, row []any, conflict bool) ([]byte, error) {
	if idx.Filter == IndexExpression {
		if ok, err := idx.MatchesPredicate(t, row); err != nil || !ok {
			return nil, err
		}
	}
	columns := idx.Columns
	if len(row) < len(columns) {
		return nil, fmt.Errorf("row has %d values for %d index columns", len(row), len(columns))
	}
	for i, column := range columns {
		pos, err := t.ColIndex(column)
		if err != nil {
			return nil, err
		}
		if pos >= len(row) {
			return nil, fmt.Errorf("row lacks indexed column %q", column)
		}
		if (i == 0 && idx.Filter != IndexExpression && !idx.Filter.Includes(row[pos])) || (conflict && row[pos] == nil) {
			return nil, nil
		}
		key = appendCanonicalIndexValue(key, row[pos])
	}
	return key, nil
}

func canonicalIndexKeyInto(key []byte, values []any) []byte {
	for _, value := range values {
		key = appendCanonicalIndexValue(key, value)
	}
	return key
}

// CanonicalIndexKey returns the durable, type-tagged composite encoding used
// by materialized secondary indexes. Paged storage uses exactly the same
// encoding so a SQL-bound key and an on-disk B+Tree key compare identically.
func CanonicalIndexKey(values []any) []byte {
	return canonicalIndexKeyInto(nil, values)
}

// AppendCanonicalIndexValue appends one value using the durable index-key
// encoding. Typed hot paths can provide stack-backed scratch space and avoid
// the growing allocations incurred by CanonicalIndexKey's general []any API.
func AppendCanonicalIndexValue(dst []byte, value any) []byte {
	return appendCanonicalIndexValue(dst, value)
}

const (
	canonicalIndexIntTag   = pager.IntegerIndexTag
	canonicalIndexFloatTag = 0x03
	canonicalIndexTextTag  = 0x04
)

// AppendCanonicalIndexInt appends an ordered integer key component.
func AppendCanonicalIndexInt(dst []byte, value int64) []byte {
	return appendIndexNumber(dst, canonicalIndexIntTag, uint64(value)^(1<<63))
}

func appendIndexNumber(dst []byte, tag byte, ordered uint64) []byte {
	var payload [8]byte
	binary.BigEndian.PutUint64(payload[:], ordered)
	return appendIndexPayload(dst, tag, payload[:])
}

func orderedFloatBits(value float64) uint64 {
	bits := math.Float64bits(value)
	if bits&(1<<63) != 0 {
		return ^bits
	}
	return bits ^ (1 << 63)
}

// AppendCanonicalIndexText appends a text key component from its encoded bytes.
func AppendCanonicalIndexText(dst, text []byte) []byte {
	return appendIndexPayload(dst, canonicalIndexTextTag, text)
}

// ReadCanonicalIndexInt consumes the next component of an ordered index key
// if it was encoded as int or int64.
func ReadCanonicalIndexInt(key []byte) (int64, []byte, bool) {
	return pager.ReadIndexInt(key)
}

// CanonicalIndexValueEqual reports whether two individual values have the
// same durable index encoding. The hot primitive forms avoid constructing
// temporary []any and []byte values, while the fallback deliberately uses the
// canonical encoder so newly supported value types retain identical behavior.
func CanonicalIndexValueEqual(left, right any) bool {
	switch value := left.(type) {
	case nil:
		return right == nil
	case bool:
		other, ok := right.(bool)
		return ok && value == other
	case int:
		switch other := right.(type) {
		case int:
			return value == other
		case int64:
			return int64(value) == other
		default:
			return false
		}
	case int64:
		switch other := right.(type) {
		case int:
			return value == int64(other)
		case int64:
			return value == other
		default:
			return false
		}
	case float64:
		other, ok := right.(float64)
		return ok && math.Float64bits(value) == math.Float64bits(other)
	case string:
		other, ok := right.(string)
		return ok && value == other
	case []byte:
		other, ok := right.([]byte)
		return ok && bytes.Equal(value, other)
	default:
		return bytes.Equal(CanonicalIndexKey([]any{left}), CanonicalIndexKey([]any{right}))
	}
}

// appendCanonicalIndexValue produces a type-tagged, length-framed encoding.
// It distinguishes NULL, empty BLOB, non-empty BLOB and text, while keeping a
// complete leading component usable as a byte prefix for composite seeks.
func appendCanonicalIndexValue(dst []byte, value any) []byte {
	var payload []byte
	switch v := value.(type) {
	case nil:
		return append(dst, 0x00)
	case bool:
		if v {
			return append(dst, 0x01, 1)
		}
		return append(dst, 0x01, 0)
	case int:
		return AppendCanonicalIndexInt(dst, int64(v))
	case int64:
		return AppendCanonicalIndexInt(dst, v)
	case float64:
		return appendIndexNumber(dst, canonicalIndexFloatTag, orderedFloatBits(v))
	case string:
		return AppendCanonicalIndexText(dst, []byte(v))
	case []byte:
		return appendIndexPayload(dst, 0x05, v)
	default:
		payload = []byte(fmt.Sprintf("%T:%v", value, value))
		return appendIndexPayload(dst, 0x7f, payload)
	}
}

func appendIndexPayload(dst []byte, tag byte, payload []byte) []byte {
	// Reserve the complete component before writing its tag and length.
	// A short key should not need separate allocations for header and data.
	dst = slices.Grow(dst, 5+len(payload))
	dst = append(dst, tag)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(payload)))
	dst = append(dst, lenBuf[:]...)
	return append(dst, payload...)
}

// cloneSecondaryIndexes deep-copies a table's indexes for an MVCC/rollback
// snapshot (see cloneTable in snapshot.go) or for the decode side of a
// GOB/JSON round trip (see diskToTable in disk_table.go). Each index's own
// clone (see SecondaryIndex.clone) prefers cloning the live skip list when
// one exists, so this never forces the O(n) Entries rebuild materialize
// performs -- calling that unconditionally here would hit every mutating
// statement that takes a rollback snapshot, reintroducing exactly the
// per-mutation O(n) cost the skip list exists to remove.
func cloneSecondaryIndexes(in map[string]*SecondaryIndex) map[string]*SecondaryIndex {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]*SecondaryIndex, len(in))
	for key, idx := range in {
		if idx == nil {
			continue
		}
		out[key] = idx.clone()
	}
	return out
}

// borrowSecondaryIndexes is cloneSecondaryIndexes without the copy: see
// SecondaryIndex.borrow.
func borrowSecondaryIndexes(in map[string]*SecondaryIndex) map[string]*SecondaryIndex {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]*SecondaryIndex, len(in))
	for key, idx := range in {
		if idx == nil {
			continue
		}
		out[key] = idx.borrow()
	}
	return out
}

// materializeSecondaryIndexesForEncode returns a fresh map[string]*SecondaryIndex
// snapshot suitable for crossing a persistence boundary (GOB/JSON encode, or
// the paged-index backend's B+Tree writer): every entry's Entries reflects
// the live skip-list state as of right now, via All's O(n) ascending walk.
// All already copies keys and row IDs, so its result can become the snapshot
// directly without storing and then copying a second full image in idx.Entries.
// Unlike cloneSecondaryIndexes, this is meant to be called only
// immediately before encoding -- never on every mutation.
func materializeSecondaryIndexesForEncode(in map[string]*SecondaryIndex) map[string]*SecondaryIndex {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]*SecondaryIndex, len(in))
	for key, idx := range in {
		if idx == nil {
			continue
		}
		idx.mu.RLock()
		var entries []IndexEntry
		if idx.fast != nil {
			entries = idx.fast.All()
		} else {
			entries = idx.copyColdEntries()
		}
		out[key] = &SecondaryIndex{Name: idx.Name, Columns: append([]string(nil), idx.Columns...), Filter: idx.Filter, Predicate: idx.Predicate, Unique: idx.Unique, Entries: entries}
		idx.mu.RUnlock()
	}
	return out
}

func cloneIndexEntries(entries []IndexEntry) []IndexEntry {
	out := make([]IndexEntry, len(entries))
	copyIndexEntries(out, entries)
	return out
}

// copyIndexEntries copies keys and postings in bounded blocks. A large key
// or posting list gets its own block. The destination may be the source
// itself when detaching the views collected by SkipList.All.
func copyIndexEntries(out, entries []IndexEntry) {
	const (
		maxBlockEntries  = 256
		maxBlockKeyBytes = 32 << 10
		maxBlockRowIDs   = 4 << 10
	)
	for start := 0; start < len(entries); {
		end, keyBytes, rowIDs := start, 0, 0
		for end < len(entries) && end-start < maxBlockEntries {
			entry := entries[end]
			if end > start && (len(entry.Key) > maxBlockKeyBytes-keyBytes || len(entry.RowIDs) > maxBlockRowIDs-rowIDs) {
				break
			}
			keyBytes += len(entry.Key)
			rowIDs += len(entry.RowIDs)
			end++
		}
		keys := make([]byte, keyBytes)
		postings := make([]int, rowIDs)
		for i := start; i < end; i++ {
			entry := entries[i]
			// Limit capacity so append cannot overwrite the next entry.
			if n := copy(keys, entry.Key); n != 0 {
				out[i].Key, keys = keys[:n:n], keys[n:]
			} else {
				out[i].Key = nil
			}
			if n := copy(postings, entry.RowIDs); n != 0 {
				out[i].RowIDs, postings = postings[:n:n], postings[n:]
			} else {
				out[i].RowIDs = nil
			}
		}
		start = end
	}
}

// Resolve column positions once for a bulk build rather than once per row.
func (t *Table) buildSecondaryIndex(idx *SecondaryIndex) (*SkipList, error) {
	positions := make([]int, len(idx.Columns))
	for i, column := range idx.Columns {
		pos, err := t.ColIndex(column)
		if err != nil {
			return nil, fmt.Errorf("index %q: %w", idx.Name, err)
		}
		positions[i] = pos
	}
	return t.buildSecondaryIndexAt(idx, positions)
}

func (t *Table) buildSecondaryIndexAt(idx *SecondaryIndex, positions []int) (*SkipList, error) {
	var predicate *IndexPredicate
	if idx.Filter == IndexExpression {
		var err error
		predicate, err = idx.CompiledPredicate(t)
		if err != nil {
			return nil, err
		}
	}
	fast := NewSkipList()
	var last [skipListMaxLevel]*skipListNode
	for i := range last {
		last[i] = fast.head
	}
	ordered := true
rows:
	for rowID, row := range t.Rows {
		if len(row) < len(positions) {
			return nil, fmt.Errorf("index %q row %d: row has %d values for %d index columns", idx.Name, rowID, len(row), len(positions))
		}
		var scratch [128]byte
		key := scratch[:0]
		unique := idx.Unique
		if predicate != nil {
			match, err := predicate.Test(row)
			if err != nil {
				return nil, fmt.Errorf("index %q row %d: %w", idx.Name, rowID, err)
			}
			if !match {
				continue
			}
		}
		for i, pos := range positions {
			if pos >= len(row) {
				return nil, fmt.Errorf("index %q row %d: row lacks indexed column %q", idx.Name, rowID, idx.Columns[i])
			}
			if i == 0 && idx.Filter != IndexExpression && !idx.Filter.Includes(row[pos]) {
				continue rows
			}
			unique = unique && row[pos] != nil
			key = appendCanonicalIndexValue(key, row[pos])
		}
		// Ordered input can link the new key at each tower's tail.
		if ordered {
			previous := last[0]
			cmp := -1
			if previous != fast.head {
				cmp = bytes.Compare(previous.key, key)
			}
			if cmp < 0 {
				fast.appendBuildNode(&last, newSinglePostingNode(key, rowID, randomSkipListLevel()), 1)
				continue
			}
			if cmp == 0 {
				if unique {
					return nil, fmt.Errorf("unique index %q: duplicate key", idx.Name)
				}
				previous.rowIDs = append(previous.rowIDs, rowID)
				fast.mutations++
				continue
			}
			// A large, disordered coordinate index otherwise makes a random
			// tower traversal per row. Only restart early in a bulk build.
			if idx.Filter == IndexAll && rowID < 64 && len(t.Rows) >= 4096 && len(positions) == 2 &&
				validNumericKey(key) && validNumericKey(key[numericComponentLen:]) {
				if sorted, err := t.buildNumericPairs(idx, positions); sorted != nil || err != nil {
					return sorted, err
				}
			}
			ordered = false
		}
		if !fast.insert(key, rowID, unique) {
			return nil, fmt.Errorf("unique index %q: duplicate key", idx.Name)
		}
	}
	fast.buildNumericBands()
	return fast, nil
}

// The numeric payloads already sort as unsigned integers. Keep the two
// type tags for mixed integer/float columns and defer framing until after
// sorting, when we know how many rows share each key.
type numericIndexPair struct {
	x, y uint64
	row  int
	tags [2]byte
}

func numericIndexValue(value any) (byte, uint64) {
	switch v := value.(type) {
	case int:
		return canonicalIndexIntTag, uint64(v) ^ (1 << 63)
	case int64:
		return canonicalIndexIntTag, uint64(v) ^ (1 << 63)
	case float64:
		return canonicalIndexFloatTag, orderedFloatBits(v)
	}
	return 0, 0
}

func compareNumericPair(a, b numericIndexPair) int {
	if a.tags[0] != b.tags[0] {
		return cmp.Compare(a.tags[0], b.tags[0])
	}
	if a.x != b.x {
		return cmp.Compare(a.x, b.x)
	}
	if a.tags[1] != b.tags[1] {
		return cmp.Compare(a.tags[1], b.tags[1])
	}
	if a.y != b.y {
		return cmp.Compare(a.y, b.y)
	}
	return a.row - b.row
}

// Size the towers together so even tall nodes share a bounded allocation.
// Cap each slice at its own boundary. A second posting for a key must never
// overwrite a neighbor's row ID. Removed nodes release their links in detach.
func numericPairNodes(remaining int) []skipListNode {
	const width = 2 * numericComponentLen
	var heights [128]uint8
	n := min(len(heights), remaining)
	total := 0
	for i := range n {
		h := randomSkipListLevel()
		heights[i] = uint8(h)
		total += h
	}
	nodes := make([]skipListNode, n)
	keys := make([]byte, width*n)
	ids := make([]int, n)
	links := make([]*skipListNode, total)
	for i := range nodes {
		h := heights[i]
		nodes[i] = skipListNode{key: keys[:0:width], rowIDs: ids[i : i+1 : i+1], forward: links[:h:h]}
		keys, links = keys[width:], links[h:]
	}
	return nodes
}

// Sort fixed-width composite keys before linking towers.
// Return nil, nil for a nonnumeric or short row so the general builder can
// preserve its encoding and diagnostics.
func (t *Table) buildNumericPairs(idx *SecondaryIndex, positions []int) (*SkipList, error) {
	pairs := make([]numericIndexPair, len(t.Rows))
	for i, row := range t.Rows {
		if len(row) < 2 || positions[0] >= len(row) || positions[1] >= len(row) {
			return nil, nil
		}
		p := &pairs[i]
		p.tags[0], p.x = numericIndexValue(row[positions[0]])
		p.tags[1], p.y = numericIndexValue(row[positions[1]])
		if p.tags[0] == 0 || p.tags[1] == 0 {
			return nil, nil
		}
		p.row = i
	}
	slices.SortFunc(pairs, compareNumericPair)

	list := NewSkipList()
	var last [skipListMaxLevel]*skipListNode
	for i := range last {
		last[i] = list.head
	}
	var nodes []skipListNode
	for i := 0; i < len(pairs); {
		p := pairs[i]
		end := i + 1
		for end < len(pairs) && pairs[end].x == p.x && pairs[end].y == p.y && pairs[end].tags == p.tags {
			if idx.Unique {
				return nil, fmt.Errorf("unique index %q: duplicate key", idx.Name)
			}
			end++
		}
		if len(nodes) == 0 {
			nodes = numericPairNodes(len(pairs) - i)
		}
		node := &nodes[0]
		nodes = nodes[1:]
		key := appendIndexNumber(node.key, p.tags[0], p.x)
		node.key = appendIndexNumber(key, p.tags[1], p.y)
		if end > i+1 {
			node.rowIDs = make([]int, end-i)
		}
		for j := range node.rowIDs {
			node.rowIDs[j] = pairs[i+j].row
		}
		list.appendBuildNode(&last, node, end-i)
		i = end
	}
	list.buildNumericBands()
	return list, nil
}
