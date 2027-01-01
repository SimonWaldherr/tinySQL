// Package pager — PageBackend integrates the page-based storage engine
// with the tinySQL StorageBackend interface.
package pager

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// ───────────────────────────────────────────────────────────────────────────
// PageBackend
// ───────────────────────────────────────────────────────────────────────────

// PageBackendConfig configures the page-based StorageBackend.
type PageBackendConfig struct {
	RowRouteBytes int64
	IOProfile     IOProfile
	Path          string // database file path (.db)
	PageSize      int    // 0 = DefaultPageSize (8 KiB)
	MaxCachePages int    // buffer pool size (0 = default 1024)
	MaxCacheBytes int64  // when positive, take precedence over MaxCachePages
	ReadOnly      bool
	// CompactAppendRows packs larger records inline when adding sequential
	// row IDs to an artifact. The on-disk record encoding stays the same.
	CompactAppendRows  bool
	CompactIntegerRows bool
	ArtifactBuild      bool // create a fresh, unpublished database without a WAL
}

// PageBackend implements a disk-based key-value store backed by B+Trees,
// a WAL for crash safety, and a buffer pool for caching.
type PageBackend struct {
	mu      sync.RWMutex
	pager   *Pager
	catalog *Catalog
	config  PageBackendConfig
	closed  bool

	// Stats counters.
	syncCount atomic.Int64
	loadCount atomic.Int64
}

// NewPageBackend opens or creates a page-based database.
func NewPageBackend(cfg PageBackendConfig) (*PageBackend, error) {
	ps := cfg.PageSize
	if ps == 0 {
		ps = DefaultPageSize
	}

	walPath := cfg.Path + ".wal"

	pager, err := OpenPager(PagerConfig{
		IOProfile:          cfg.IOProfile,
		DBPath:             cfg.Path,
		WALPath:            walPath,
		PageSize:           ps,
		MaxCachePages:      cfg.MaxCachePages,
		MaxCacheBytes:      cfg.MaxCacheBytes,
		ReadOnly:           cfg.ReadOnly,
		ArtifactBuild:      cfg.ArtifactBuild,
		CompactIntegerRows: cfg.CompactIntegerRows,
	})
	if err != nil {
		return nil, fmt.Errorf("open page backend: %w", err)
	}
	if cfg.ReadOnly && cfg.RowRouteBytes > 0 && pager.Superblock().PageCount > uint64(pager.pool.maxPages) {
		pager.routes.configure(cfg.RowRouteBytes)
	}
	cfg.CompactIntegerRows = pager.Superblock().FeatureFlags&FeatureCompactIntegers != 0

	var cat *Catalog
	if cfg.ReadOnly {
		if pager.Superblock().CatalogRoot == InvalidPageID {
			_ = pager.Close()
			return nil, fmt.Errorf("read-only page backend has no published catalog")
		}
		cat, err = OpenCatalog(pager, 0)
		if err != nil {
			_ = pager.Close()
			return nil, fmt.Errorf("open read-only catalog: %w", err)
		}
	} else {
		// Open or create catalog within a transaction.
		txID, txErr := pager.BeginTx()
		if txErr != nil {
			_ = pager.Close()
			return nil, txErr
		}
		cat, err = OpenCatalog(pager, txID)
		if err != nil {
			_ = pager.Close()
			return nil, fmt.Errorf("open catalog: %w", err)
		}
		// Update superblock with catalog root.
		pager.UpdateSuperblock(func(sb *Superblock) {
			sb.CatalogRoot = cat.Root()
		})
		if err := pager.CommitTx(txID); err != nil {
			_ = pager.Close()
			return nil, err
		}
	}

	return &PageBackend{
		pager:   pager,
		catalog: cat,
		config:  cfg,
	}, nil
}

// ── Column conversion helpers ─────────────────────────────────────────────

func columnsToCatalog(cols []ColumnInfo) []CatalogColumn {
	out := make([]CatalogColumn, len(cols))
	for i, c := range cols {
		cc := CatalogColumn{
			Name:          c.Name,
			NotNull:       c.NotNull,
			StrictJSON:    c.StrictJSON,
			AutoIncrement: c.AutoIncrement,
			Type:          c.Type,
			Constraint:    c.Constraint,
			PtrTable:      c.PointerTable,
		}
		if c.FKTable != "" {
			cc.FKTable = c.FKTable
			cc.FKColumn = c.FKColumn
		}
		out[i] = cc
	}
	return out
}

func catalogToColumns(cats []CatalogColumn) []ColumnInfo {
	out := make([]ColumnInfo, len(cats))
	for i, cc := range cats {
		out[i] = ColumnInfo{
			Name:          cc.Name,
			NotNull:       cc.NotNull,
			StrictJSON:    cc.StrictJSON,
			AutoIncrement: cc.AutoIncrement,
			Type:          cc.Type,
			Constraint:    cc.Constraint,
			FKTable:       cc.FKTable,
			FKColumn:      cc.FKColumn,
			PointerTable:  cc.PtrTable,
		}
	}
	return out
}

// ColumnInfo is a simplified, pager-internal column descriptor that does not
// import the storage package (to avoid circular dependencies).
type ColumnInfo struct {
	Name          string
	Type          int // ColType as int
	Constraint    int // ConstraintType as int
	FKTable       string
	FKColumn      string
	PointerTable  string
	NotNull       bool
	StrictJSON    bool
	AutoIncrement bool
}

// ── Table I/O ─────────────────────────────────────────────────────────────

// TableData is the pager-level representation of a table. Higher layers
// convert between TableData and storage.Table.
type TableData struct {
	Name              string
	Columns           []ColumnInfo
	Rows              [][]any
	Indexes           []IndexInfo
	IsTemp            bool
	Version           int
	StructVersion     int
	AutoIncrementLast int64
	FTSIndexes        []byte
	VectorIndexes     []byte
}

// LoadTable retrieves all rows of a table from its B+Tree.
func (pb *PageBackend) LoadTable(tenant, name string) (*TableData, error) {
	pb.mu.RLock()
	defer pb.mu.RUnlock()

	pb.loadCount.Add(1)

	entry, err := pb.catalog.GetEntry(tenant, name)
	if err != nil {
		return nil, err
	}
	if entry == nil {
		return nil, nil // not found
	}

	// Reloading a table rebuilds its unique indexes from the decoded rows.
	// Keep integer tags intact: a float64 would encode as a different key,
	// allowing a duplicate after restart and rounding large identifiers.
	exactIntegers := pb.config.CompactIntegerRows
	for _, index := range entry.Indexes {
		if index.Unique {
			exactIntegers = true
			break
		}
	}
	// Read all rows from the table's B+Tree.
	bt := NewBTree(pb.pager, entry.RootPageID)
	rows := make([][]any, 0, entry.RowCount)
	scratch := pb.pager.rowScanScratch(context.Background(), pb.pager.limits.adaptive)
	defer scratch.releaseWindow()
	var decodeErr error
	err = bt.scanRangeWithScratch(RowKey(0), nil, nil, &scratch, func(key, val []byte, owned bool) bool {
		var row []any
		row, decodeErr = unmarshalRowInto(val, !owned, nil, exactIntegers)
		if decodeErr != nil {
			return false
		}
		rows = append(rows, row)
		return true
	})
	if decodeErr != nil {
		err = decodeErr
	}
	if err != nil {
		return nil, fmt.Errorf("load table %s/%s: %w", tenant, name, err)
	}

	return &TableData{
		Name:              entry.Table,
		Columns:           catalogToColumns(entry.Columns),
		Rows:              rows,
		Indexes:           cloneIndexInfos(entry.Indexes),
		Version:           entry.Version,
		StructVersion:     entry.StructVersion,
		AutoIncrementLast: entry.AutoIncrementLast,
		FTSIndexes:        append([]byte(nil), entry.FTSIndexes...),
		VectorIndexes:     append([]byte(nil), entry.VectorIndexes...),
	}, nil
}

// Compact files keep integer cells as int64 when materializing rows. A
// subsequent table rebuild can then write the same values and tags.
func (pb *PageBackend) decodeRow(data []byte, copyBytes bool) ([]any, error) {
	return unmarshalRowInto(data, copyBytes, nil, pb.config.CompactIntegerRows)
}

// ScanTableRows streams a table's rows to fn in key order, one B+Tree leaf
// page at a time, instead of collecting them all into one slice the way
// LoadTable does. fn returning false stops the scan early, same as
// BTree.ScanRange. Memory use is bounded by one leaf's worth of rows (plus
// whatever overflow pages a single oversized row needs), not by the table's
// total size -- the reader side of the same "larger than memory" property
// AppendRows gives the writer side. ExportMBTiles (internal/importer) is the
// motivating caller: writing out a tileset larger than memory should not
// need loading it into memory first.
func (pb *PageBackend) ScanTableRows(tenant, name string, fn func(row []any) bool) error {
	pb.mu.RLock()
	defer pb.mu.RUnlock()

	entry, err := pb.catalog.GetEntry(tenant, name)
	if err != nil {
		return err
	}
	if entry == nil {
		return fmt.Errorf("scan rows: no such table %s/%s", tenant, name)
	}

	bt := NewBTree(pb.pager, entry.RootPageID)
	scratch := pb.pager.rowScanScratch(context.Background(), pb.pager.limits.adaptive)
	defer scratch.releaseWindow()
	var decodeErr error
	err = bt.scanRangeWithScratch(RowKey(0), nil, nil, &scratch, func(key, val []byte, owned bool) bool {
		row, decErr := pb.decodeRow(val, !owned)
		if decErr != nil {
			decodeErr = decErr
			return false
		}
		return fn(row)
	})
	if decodeErr != nil {
		return fmt.Errorf("scan table %s/%s: %w", tenant, name, decodeErr)
	}
	if err != nil {
		return fmt.Errorf("scan table %s/%s: %w", tenant, name, err)
	}
	return nil
}

// ScanTableRowsBatch decodes at most limit rows after afterKey and releases
// the backend read lock before returning them to the caller. It is the cursor
// building block for slow network result streams: unlike ScanTableRows, a
// blocked consumer can never retain pb.mu's read side while it waits.
//
// nextKey is the final returned table key. When done is false, pass it as
// afterKey to continue. A full final batch can conservatively report done
// false; one cheap empty follow-up call then establishes EOF without risking a
// missed last row.
func (pb *PageBackend) ScanTableRowsBatch(tenant, name string, afterKey []byte, limit int) (rows [][]any, nextKey []byte, done bool, err error) {
	if limit <= 0 {
		return nil, nil, false, fmt.Errorf("scan table batch limit must be positive")
	}
	pb.mu.RLock()
	defer pb.mu.RUnlock()

	entry, err := pb.catalog.GetEntry(tenant, name)
	if err != nil {
		return nil, nil, false, err
	}
	if entry == nil {
		return nil, nil, false, fmt.Errorf("scan rows: no such table %s/%s", tenant, name)
	}

	start := RowKey(0)
	if len(afterKey) > 0 {
		start = afterKey
	}
	rows = make([][]any, 0, limit)
	bt := NewBTree(pb.pager, entry.RootPageID)
	var scratch overflowReadScratch
	var decodeErr error
	full := false
	err = bt.scanRangeWithScratch(start, nil, nil, &scratch, func(key, value []byte, owned bool) bool {
		if len(afterKey) > 0 && bytes.Compare(key, afterKey) <= 0 {
			return true
		}
		var row []any
		row, decodeErr = pb.decodeRow(value, !owned)
		if decodeErr != nil {
			return false
		}
		rows = append(rows, row)
		nextKey = append(nextKey[:0], key...)
		if len(rows) == limit {
			full = true
			return false
		}
		return true
	})
	if decodeErr != nil {
		return nil, nil, false, fmt.Errorf("scan table %s/%s: %w", tenant, name, decodeErr)
	}
	if err != nil {
		return nil, nil, false, fmt.Errorf("scan table %s/%s: %w", tenant, name, err)
	}
	return rows, nextKey, !full, nil
}

// SaveTable persists all rows of a table into a B+Tree.
// This replaces the entire table contents (drop + recreate of the tree).
func (pb *PageBackend) SaveTable(tenant string, td *TableData) error {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	txID, err := pb.pager.BeginTx()
	if err != nil {
		return err
	}

	// Check if table already exists.
	existingEntry, _ := pb.catalog.GetEntry(tenant, td.Name)

	// Free old B+Tree pages if replacing an existing table.
	if existingEntry != nil {
		oldBT := NewBTree(pb.pager, existingEntry.RootPageID)
		oldBT.FreeAllPages()
		for _, index := range existingEntry.Indexes {
			if index.RootPageID != InvalidPageID {
				NewBTree(pb.pager, index.RootPageID).FreeAllPages()
			}
		}
	}

	root, err := pb.rebuildTableRows(txID, td.Rows)
	if err != nil {
		_ = pb.pager.AbortTx(txID)
		return err
	}

	indexes := make([]IndexInfo, 0, len(td.Indexes))
	for _, index := range td.Indexes {
		indexRoot, err := pb.rebuildIndex(txID, index)
		if err != nil {
			_ = pb.pager.AbortTx(txID)
			return fmt.Errorf("rebuild index %s: %w", index.Name, err)
		}
		index.RootPageID = indexRoot
		index.detectSequence(len(td.Rows))
		if !index.Unique {
			index.IndexedRows = 0
			for _, entry := range index.Entries {
				if len(entry.Key) != 0 {
					index.IndexedRows += int64(len(entry.RowIDs))
				}
			}
		}
		index.Entries = nil
		indexes = append(indexes, index)
	}

	// Update catalog.
	version := td.Version
	if existingEntry != nil {
		version = existingEntry.Version + 1
	}
	catEntry := CatalogEntry{
		Tenant:            tenant,
		Table:             td.Name,
		RootPageID:        root,
		Columns:           columnsToCatalog(td.Columns),
		Indexes:           indexes,
		RowCount:          int64(len(td.Rows)),
		Version:           version,
		StructVersion:     td.StructVersion,
		AutoIncrementLast: td.AutoIncrementLast,
		FTSIndexes:        append([]byte(nil), td.FTSIndexes...),
		VectorIndexes:     append([]byte(nil), td.VectorIndexes...),
	}
	if err := pb.catalog.PutEntry(txID, catEntry); err != nil {
		_ = pb.pager.AbortTx(txID)
		return err
	}
	// Update superblock catalog root in case it changed.
	pb.pager.UpdateSuperblock(func(sb *Superblock) {
		sb.CatalogRoot = pb.catalog.Root()
	})

	if err := pb.pager.CommitTx(txID); err != nil {
		return err
	}

	return nil
}

func (pb *PageBackend) rebuildTableRows(txID TxID, rows [][]any) (PageID, error) {
	builder := newOrderedTreeBuilder(pb.pager, txID)
	defer builder.releaseLeaf()
	builder.tree.overflowThresh = btreeRecordCapacity(pb.pager.pageSize) / 2
	var encBuf []byte
	var key [8]byte
	for i, row := range rows {
		binary.BigEndian.PutUint64(key[:], uint64(i))
		encBuf = marshalRow(row, encBuf, pb.config.CompactIntegerRows)
		if err := builder.append(key[:], encBuf); err != nil {
			return InvalidPageID, fmt.Errorf("insert row %d: %w", i, err)
		}
	}
	return builder.tree.Root(), builder.finish()
}

func (pb *PageBackend) rebuildIndex(txID TxID, index IndexInfo) (PageID, error) {
	ordered := true
	for i, entry := range index.Entries {
		if len(entry.Key) == 0 || len(entry.RowIDs) == 0 {
			return InvalidPageID, fmt.Errorf("invalid entry at position %d", i)
		}
		if i > 0 && bytes.Compare(index.Entries[i-1].Key, entry.Key) >= 0 {
			ordered = false
		}
	}

	var tree *BTree
	var builder *orderedTreeBuilder
	var insert func([]byte, []byte) error
	if ordered {
		builder = newOrderedTreeBuilder(pb.pager, txID)
		defer builder.releaseLeaf()
		tree, insert = builder.tree, builder.append
	} else {
		var err error
		tree, err = CreateBTree(pb.pager, txID)
		if err != nil {
			return InvalidPageID, err
		}
		insert = func(key, value []byte) error { return tree.Insert(txID, key, value) }
	}
	var encoded []byte
	for _, entry := range index.Entries {
		encoded = appendRowIDs(encoded[:0], entry.RowIDs)
		if err := insert(entry.Key, encoded); err != nil {
			return InvalidPageID, err
		}
	}
	if builder != nil {
		if err := builder.finish(); err != nil {
			return InvalidPageID, err
		}
	}
	return tree.Root(), nil
}

// AppendRows adds a batch to the existing table and secondary-index trees
// in place. Importers use it to build archives without loading the complete
// table into memory.
//
// newIndexKeys maps each index name to canonical keys in row order. An empty
// key skips that row for the index. Duplicate keys for unique indexes are
// rejected before any rows or index entries are inserted.
//
// Returns the row ID assigned to newRows[0]; subsequent rows are numbered
// sequentially from there.
func (pb *PageBackend) AppendRows(tenant, name string, newRows [][]any, newIndexKeys map[string][][]byte) (int64, error) {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	entry, err := pb.catalog.GetEntry(tenant, name)
	if err != nil {
		return 0, err
	}
	if entry == nil {
		return 0, fmt.Errorf("append rows: no such table %s/%s", tenant, name)
	}

	txID, err := pb.pager.BeginTx()
	if err != nil {
		return 0, err
	}

	firstRowID := entry.RowCount
	bt := NewBTree(pb.pager, entry.RootPageID)
	if pb.config.CompactAppendRows {
		bt.overflowThresh = btreeRecordCapacity(pb.pager.pageSize) / 2
		bt.packRightEdge = true
		bt.compactOverflowTail = pb.config.ArtifactBuild
	}
	// Unique secondary indexes must reject duplicates before any row or index
	// page is changed. BTree.Insert is an upsert primitive, so silently letting
	// it see a duplicate would overwrite an existing locator and make an import
	// appear successful while losing a tile.
	var local [4]uniqueBatch
	batches := local[:0]
	if len(entry.Indexes) <= cap(batches) {
		batches = batches[:len(entry.Indexes)]
	} else {
		batches = make([]uniqueBatch, len(entry.Indexes))
	}
	for i, index := range entry.Indexes {
		if !index.Unique {
			continue
		}
		keys, ok := newIndexKeys[index.Name]
		if !ok {
			continue
		}
		idxTree := NewBTree(pb.pager, index.RootPageID)
		keys = keys[:min(len(keys), len(newRows))]
		if err := batches[i].check(idxTree, index.Name, keys); err != nil {
			_ = pb.pager.AbortTx(txID)
			return 0, err
		}
	}
	if err := pb.appendTableRows(bt, txID, firstRowID, newRows); err != nil {
		_ = pb.pager.AbortTx(txID)
		return 0, err
	}
	entry.RootPageID = bt.Root()

	for idxPos := range entry.Indexes {
		idx := &entry.Indexes[idxPos]
		keys, ok := newIndexKeys[idx.Name]
		idx.extendSequence(firstRowID, len(newRows), keys)
		if !ok {
			continue
		}
		idxTree := NewBTree(pb.pager, idx.RootPageID)
		idxTree.appendLeaf = batches[idxPos].leaf
		idxTree.packRightEdge = idxTree.appendLeaf != InvalidPageID
		keys = keys[:min(len(keys), len(newRows))]
		if idx.Unique {
			err = pb.appendIndexRows(idxTree, txID, firstRowID, keys, batches[idxPos])
		} else {
			err = pb.appendPostingLists(idxTree, txID, firstRowID, keys)
			for _, key := range keys {
				if len(key) != 0 {
					idx.IndexedRows++
				}
			}
		}
		if err != nil {
			_ = pb.pager.AbortTx(txID)
			return 0, fmt.Errorf("append index %s: %w", idx.Name, err)
		}
		idx.RootPageID = idxTree.Root()
	}

	entry.RowCount = firstRowID + int64(len(newRows))
	// The append path updates the catalog without a full SaveTable.
	for i, col := range entry.Columns {
		if !col.AutoIncrement {
			continue
		}
		for _, row := range newRows {
			if i >= len(row) {
				continue
			}
			switch id := row[i].(type) {
			case int:
				entry.AutoIncrementLast = max(entry.AutoIncrementLast, int64(id))
			case int64:
				entry.AutoIncrementLast = max(entry.AutoIncrementLast, id)
			}
		}
	}
	entry.Version++
	if err := pb.catalog.PutEntry(txID, *entry); err != nil {
		_ = pb.pager.AbortTx(txID)
		return 0, err
	}
	pb.pager.UpdateSuperblock(func(sb *Superblock) {
		sb.CatalogRoot = pb.catalog.Root()
		if bt.usedOverflowTail {
			sb.FeatureFlags |= FeatureOverflowTail
		}
	})
	if err := pb.pager.CommitTx(txID); err != nil {
		return 0, err
	}

	// Checkpoint after each batch so dirty pages become eligible for eviction.
	// Retaining every dirty page would grow the cache and make eviction scan
	// more unevictable pages as the import proceeds.
	if err := pb.syncLocked(); err != nil {
		return firstRowID, fmt.Errorf("checkpoint after append: %w", err)
	}

	return firstRowID, nil
}

func (pb *PageBackend) appendTableRows(tree *BTree, txID TxID, firstRowID int64, rows [][]any) error {
	var key [8]byte
	var builder *orderedTreeBuilder
	if pb.config.ArtifactBuild && tree.packRightEdge && len(rows) > 0 {
		binary.BigEndian.PutUint64(key[:], uint64(firstRowID))
		var err error
		builder, err = resumeOrderedTreeBuilder(tree, txID, InvalidPageID, key[:])
		if err != nil {
			return fmt.Errorf("open table append leaf: %w", err)
		}
		if builder != nil {
			defer builder.releaseLeaf()
		}
	}
	var encoded []byte
	for i, row := range rows {
		binary.BigEndian.PutUint64(key[:], uint64(firstRowID+int64(i)))
		encoded = marshalRow(row, encoded, pb.config.CompactIntegerRows)
		var err error
		if builder != nil {
			err = builder.append(key[:], encoded)
		} else {
			err = tree.Insert(txID, key[:], encoded)
		}
		if err != nil {
			return fmt.Errorf("append row %d: %w", i, err)
		}
	}
	if builder != nil {
		return builder.finish()
	}
	return nil
}

// uniqueBatch keeps the table in input order. For an unordered batch
// only the permutation of row positions needs sorting, never the keys
// or payloads. A nil order means every position is already in key order.
type uniqueBatch struct {
	leaf  PageID
	order []int
}

func (b *uniqueBatch) check(tree *BTree, name string, keys [][]byte) error {
	if len(keys) == 0 {
		return nil
	}
	first := keys[0]
	// A strictly increasing run needs neither an order slice nor a
	// second duplicate check. Sparse batches leave empty keys out.
	ordered := len(first) != 0
	for i := 1; ordered && i < len(keys); i++ {
		ordered = bytes.Compare(keys[i-1], keys[i]) < 0
	}
	if !ordered {
		b.order = sortedKeyPositions(keys)
		if len(b.order) == 0 {
			return nil
		}
		first = keys[b.order[0]]
		for i := 1; i < len(b.order); i++ {
			prev, pos := b.order[i-1], b.order[i]
			if bytes.Equal(keys[prev], keys[pos]) {
				return fmt.Errorf("append index %s row %d: duplicate key within batch", name, pos)
			}
		}
	}
	leaf, err := tree.appendLeafAfter(first)
	if err != nil {
		return fmt.Errorf("check index %s: %w", name, err)
	}
	b.leaf = leaf
	if leaf != InvalidPageID {
		return nil
	}
	// An overlapping strip can contain keys already on disk.
	for i := range b.count(keys) {
		pos := b.position(i)
		found, err := tree.GetValue(keys[pos], func([]byte) error { return nil })
		if err != nil {
			return fmt.Errorf("check index %s row %d: %w", name, pos, err)
		}
		if found {
			return fmt.Errorf("append index %s row %d: duplicate key", name, pos)
		}
	}
	return nil
}

func (b uniqueBatch) count(keys [][]byte) int {
	if b.order != nil {
		return len(b.order)
	}
	return len(keys)
}

func (b uniqueBatch) position(i int) int {
	if b.order != nil {
		return b.order[i]
	}
	return i
}

func sortedKeyPositions(keys [][]byte) []int {
	order := make([]int, 0, len(keys))
	for i, key := range keys {
		if len(key) != 0 {
			order = append(order, i)
		}
	}
	slices.SortFunc(order, func(a, b int) int {
		if d := bytes.Compare(keys[a], keys[b]); d != 0 {
			return d
		}
		return a - b
	})
	return order
}

// appendPostingLists updates each distinct key once per batch. Physical
// positions break ties so the appended locators stay in table order.
func (pb *PageBackend) appendPostingLists(tree *BTree, txID TxID, firstRowID int64, keys [][]byte) error {
	order := sortedKeyPositions(keys)
	if len(order) == 0 {
		return nil
	}
	var builder *orderedTreeBuilder
	if pb.config.ArtifactBuild {
		var err error
		builder, err = resumeOrderedTreeBuilder(tree, txID, InvalidPageID, keys[order[0]])
		if err != nil {
			return err
		}
		if builder != nil {
			defer builder.releaseLeaf()
		}
	}
	var scratch overflowReadScratch
	var locator []byte
	for len(order) > 0 {
		key := keys[order[0]]
		n := 1
		for n < len(order) && bytes.Equal(key, keys[order[n]]) {
			n++
		}
		// Copy the existing big-endian IDs while the old leaf is pinned.
		// A right-edge builder has already proved every key is new.
		locator = binary.BigEndian.AppendUint32(locator[:0], 0)
		if builder == nil {
			_, err := tree.getValueWithScratch(key, &scratch, func(value []byte, _ bool) error {
				payload, err := rowLocatorPayload(value)
				if err != nil {
					return err
				}
				locator = append(locator, payload...)
				return nil
			})
			if err != nil {
				return err
			}
		}
		if uint64(len(locator))+8*uint64(n) > min(uint64(math.MaxUint32), uint64(math.MaxInt)) {
			return fmt.Errorf("row locator exceeds the maximum record size")
		}
		locator = slices.Grow(locator, 8*n)
		for _, pos := range order[:n] {
			locator = binary.BigEndian.AppendUint64(locator, uint64(firstRowID+int64(pos)))
		}
		binary.BigEndian.PutUint32(locator, uint32((len(locator)-4)/8))
		var err error
		if builder != nil {
			err = builder.append(key, locator)
		} else {
			err = tree.Insert(txID, key, locator)
		}
		if err != nil {
			return err
		}
		order = order[n:]
	}
	if builder != nil {
		return builder.finish()
	}
	return nil
}

func (pb *PageBackend) appendIndexRows(tree *BTree, txID TxID, firstRowID int64, keys [][]byte, batch uniqueBatch) error {
	var builder *orderedTreeBuilder
	if pb.config.ArtifactBuild && tree.appendLeaf != InvalidPageID && batch.count(keys) > 0 {
		var err error
		builder, err = resumeOrderedTreeBuilder(tree, txID, tree.appendLeaf, keys[batch.position(0)])
		if err != nil {
			return err
		}
		if builder != nil {
			defer builder.releaseLeaf()
		}
	}
	var locator [12]byte
	binary.BigEndian.PutUint32(locator[:4], 1)
	for j := range batch.count(keys) {
		i := batch.position(j)
		key := keys[i]
		binary.BigEndian.PutUint64(locator[4:], uint64(firstRowID+int64(i)))
		var err error
		if builder != nil {
			err = builder.append(key, locator[:])
		} else {
			err = tree.Insert(txID, key, locator[:])
		}
		if err != nil {
			return fmt.Errorf("entry %d: %w", i, err)
		}
	}
	if builder != nil {
		return builder.finish()
	}
	return nil
}

// LookupIndexRows follows an immutable secondary-index B+Tree and loads only
// referenced row records from the table B+Tree. It intentionally bypasses
// LoadTable, which materializes all rows for compatibility callers.
func (pb *PageBackend) LookupIndexRows(tenant, table, indexName string, key []byte) ([][]any, bool, error) {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	entry, err := pb.catalog.GetEntry(tenant, table)
	if err != nil || entry == nil {
		return nil, false, err
	}
	var index *IndexInfo
	for i := range entry.Indexes {
		if strings.EqualFold(entry.Indexes[i].Name, indexName) {
			index = &entry.Indexes[i]
			break
		}
	}
	if index == nil || index.RootPageID == InvalidPageID {
		return nil, false, nil
	}
	return pb.lookupIndexRowsLocked(entry.RootPageID, index.RootPageID, indexName, key)
}

// LookupIndexRowsByRoot is the locator form of LookupIndexRows. A caller that
// has already validated an immutable catalog entry can bypass the catalog
// B+Tree and JSON decode on every point lookup. Roots are only accepted from
// the same open PageBackend; they are not a portable public file-format API.
func (pb *PageBackend) LookupIndexRowsByRoot(tableRoot, indexRoot PageID, indexName string, key []byte) ([][]any, bool, error) {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	if tableRoot == InvalidPageID || indexRoot == InvalidPageID {
		return nil, false, nil
	}
	return pb.lookupIndexRowsLocked(tableRoot, indexRoot, indexName, key)
}

// LookupUniqueIndexRowByRoot returns an owned row for a complete unique key.
func (pb *PageBackend) LookupUniqueIndexRowByRoot(tableRoot, indexRoot PageID, indexName string, key []byte) ([]any, bool, error) {
	var row []any
	found, err := pb.visitUniqueIndexRow(tableRoot, indexRoot, indexName, key, nil, func(encoded []byte, owned bool) error {
		var err error
		row, err = pb.decodeRow(encoded, !owned)
		return err
	})
	return row, found, err
}

// LookupProjectedUniqueIndexRowByRoot preserves column positions while avoiding
// assembly of large unrequested fields in overflow chains.
func (pb *PageBackend) LookupProjectedUniqueIndexRowByRoot(ctx context.Context, tableRoot, indexRoot PageID, indexName string, key []byte, columns []bool) ([]any, bool, error) {
	if !slices.Contains(columns, false) {
		if ctx != nil && ctx.Err() != nil {
			return nil, false, context.Cause(ctx)
		}
		return pb.LookupUniqueIndexRowByRoot(tableRoot, indexRoot, indexName, key)
	}
	return pb.lookupProjection(ctx, tableRoot, indexRoot, indexName, key, columns, -1)
}

// LookupProjectedRow reads a physical row whose position was proved at build time.
func (pb *PageBackend) LookupProjectedRow(ctx context.Context, tableRoot PageID, id int64, columns []bool) ([]any, bool, error) {
	return pb.lookupProjection(ctx, tableRoot, InvalidPageID, "", nil, columns, id)
}

func (pb *PageBackend) lookupProjection(ctx context.Context, tableRoot, indexRoot PageID, indexName string, key []byte, columns []bool, id int64) ([]any, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, false, context.Cause(ctx)
	}
	var scratch *overflowReadScratch
	if slices.Contains(columns, false) {
		scan := pb.pager.rowScanScratch(ctx, false)
		scratch = &scan
		defer scratch.releaseWindow()
		scratch.keepColumn = func(i int) bool { return i < len(columns) && columns[i] }
	}
	var row []any
	visit := func(encoded []byte, owned bool) error {
		if ctx != nil && ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if scratch == nil {
			var err error
			row, err = pb.decodeRow(encoded, !owned)
			return err
		}
		row = make([]any, len(columns))
		if err := decodeProjectedRow(encoded, row, columns, pb.config.CompactIntegerRows); err != nil {
			return err
		}
		// Inline BLOBs must outlive the pin. A BLOB larger than a page can
		// only reside in this lookup's private overflow buffer. Transfer it
		// with capacity clipped so appending cannot overwrite another field.
		for i, value := range row {
			if b, ok := value.([]byte); ok {
				if len(b) > pb.pager.pageSize {
					row[i] = b[:len(b):len(b)]
				} else {
					row[i] = slices.Clone(b)
				}
			}
		}
		return nil
	}
	var found bool
	var err error
	if id >= 0 {
		pb.mu.RLock()
		defer pb.mu.RUnlock()
		found, err = NewBTree(pb.pager, tableRoot).getValueWithScratch(RowKey(id), scratch, visit)
		if !found && err == nil {
			err = fmt.Errorf("missing physical row %d in integer sequence", id)
		}
	} else {
		found, err = pb.visitUniqueIndexRow(tableRoot, indexRoot, indexName, key, scratch, visit)
	}
	if err != nil {
		return nil, false, err
	}
	return row, found, nil
}

// LookupUniqueIndexRowColumnByRoot resolves one unique index entry and decodes
// only the requested table column. It avoids allocating a row-ID slice, an
// outer rows slice and values for columns the typed caller does not consume.
func (pb *PageBackend) LookupUniqueIndexRowColumnByRoot(tableRoot, indexRoot PageID, indexName string, key []byte, column int, visit func(any) error) (bool, error) {
	return pb.visitUniqueIndexRow(tableRoot, indexRoot, indexName, key, nil, func(encoded []byte, owned bool) error {
		value, err := unmarshalRowColumnValue(encoded, column, !owned, pb.config.CompactIntegerRows)
		if err != nil {
			return err
		}
		return visit(value)
	})
}

// VisitUniqueIndexRowTextByRoot exposes the encoded text bytes from one column.
// The bytes are read-only and valid only during the callback.
func (pb *PageBackend) VisitUniqueIndexRowTextByRoot(tableRoot, indexRoot PageID, indexName string, key []byte, column int, visit func([]byte)) (bool, error) {
	return pb.visitUniqueIndexRow(tableRoot, indexRoot, indexName, key, nil, func(encoded []byte, _ bool) error {
		text, err := rowColumnPayload(encoded, column, tagString, tagLongString)
		if err != nil {
			return err
		}
		visit(text)
		return nil
	})
}

// LookupUniqueIndexRowBytesColumnByRoot is the concrete-BLOB variant of
// LookupUniqueIndexRowColumnByRoot. It is for typed serving paths that always
// read a BLOB column (notably immutable tile artifacts), avoiding interface
// boxing and a type assertion per request.
func (pb *PageBackend) LookupUniqueIndexRowBytesColumnByRoot(tableRoot, indexRoot PageID, indexName string, key []byte, column int, visit func([]byte) error) (bool, error) {
	return pb.lookupUniqueIndexRowBytesColumn(tableRoot, indexRoot, indexName, key, column, nil, visit)
}

// SequentialIndexBytesLookup keeps read-only index and table leaves pinned
// between lookups. Use it from one goroutine and do not copy it after use.
type SequentialIndexBytesLookup struct {
	backend      *PageBackend
	index, table btreeLeafLookup
	indexName    string
	column       int
	scratch      overflowReadScratch
	borrow       bool
}

func (pb *PageBackend) NewSequentialUniqueIndexBytesLookup(tableRoot, indexRoot PageID, indexName string, column int, borrow bool) SequentialIndexBytesLookup {
	lookup := SequentialIndexBytesLookup{
		backend:   pb,
		index:     btreeLeafLookup{tree: *NewBTree(pb.pager, indexRoot)},
		table:     btreeLeafLookup{tree: *NewBTree(pb.pager, tableRoot)},
		indexName: indexName,
		column:    column,
		borrow:    borrow,
	}
	if borrow {
		lookup.scratch = pb.pager.auditOverflowScratch()
		if lookup.scratch.readAhead != nil {
			// An overflow read can refill its scratch window while it still
			// borrows the table leaf. Give the leaf a separate window.
			lookup.table.readAhead = new(pageReadWindow)
		}
	}
	return lookup
}

// Lookup passes owned bytes to visit, or a read-only view valid until visit
// returns when borrow was requested. Do not call Lookup or Close from visit.
func (lookup *SequentialIndexBytesLookup) Lookup(key []byte, visit func([]byte) error) (bool, error) {
	pb := lookup.backend
	var scratch *overflowReadScratch
	if lookup.borrow {
		scratch = &lookup.scratch
	}
	tableRoot, indexRoot := lookup.table.tree.root, lookup.index.tree.root
	if !pb.pager.readOnly {
		return pb.lookupUniqueIndexRowBytesColumn(tableRoot, indexRoot, lookup.indexName, key, lookup.column, scratch, visit)
	}
	return lookup.visitRow(key, scratch, func(encoded []byte, owned bool) error {
		value, err := unmarshalRowBytesColumn(encoded, lookup.column, !lookup.borrow && !owned)
		if err != nil {
			return err
		}
		return visit(value)
	})
}

// VisitText visits a text column without copying it. The slice is valid only
// during the callback, including on an overflow-backed row.
func (lookup *SequentialIndexBytesLookup) VisitText(key []byte, visit func([]byte)) (bool, error) {
	pb := lookup.backend
	if !pb.pager.readOnly {
		return pb.VisitUniqueIndexRowTextByRoot(lookup.table.tree.root, lookup.index.tree.root, lookup.indexName, key, lookup.column, visit)
	}
	return lookup.visitRow(key, nil, func(encoded []byte, _ bool) error {
		text, err := rowColumnPayload(encoded, lookup.column, tagString, tagLongString)
		if err != nil {
			return err
		}
		visit(text)
		return nil
	})
}

func (lookup *SequentialIndexBytesLookup) visitRow(key []byte, scratch *overflowReadScratch, visit func([]byte, bool) error) (bool, error) {
	pb := lookup.backend
	tableRoot, indexRoot := lookup.table.tree.root, lookup.index.tree.root
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	if tableRoot == InvalidPageID || indexRoot == InvalidPageID {
		return false, nil
	}
	rowID, found, err := lookup.index.resolveUniqueKey(key, lookup.indexName)
	if err != nil || !found {
		return found, err
	}
	return lookup.table.visitIndexedRow(rowID, lookup.indexName, scratch, visit)
}

// ResolveRowID follows only the index half of an immutable lookup. The result
// is valid only for this table on this open, read-only database.
func (lookup *SequentialIndexBytesLookup) ResolveRowID(key []byte) (int64, bool, error) {
	pb := lookup.backend
	if !pb.pager.readOnly {
		return 0, false, errors.New("row locator requires read-only pager")
	}
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	return lookup.index.resolveUniqueKey(key, lookup.indexName)
}

func (lookup *btreeLeafLookup) resolveUniqueKey(key []byte, name string) (int64, bool, error) {
	var rowID int64
	found, err := lookup.visitValue(key, nil, func(value []byte, _ bool) error {
		var err error
		rowID, err = uniqueIndexRowID(value, name)
		return err
	})
	return rowID, found, err
}

// LookupRowID returns the same caller-owned bytes as Lookup, using a locator
// resolved earlier on this immutable table. It cannot be used in borrow mode.
func (lookup *SequentialIndexBytesLookup) LookupRowID(rowID int64, visit func([]byte) error) (bool, error) {
	pb := lookup.backend
	if !pb.pager.readOnly || lookup.borrow {
		return false, errors.New("expected read-only, owning row lookup")
	}
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	return lookup.table.visitIndexedRow(rowID, lookup.indexName, nil, func(encoded []byte, owned bool) error {
		value, err := unmarshalRowBytesColumn(encoded, lookup.column, !owned)
		if err != nil {
			return err
		}
		return visit(value)
	})
}

func (lookup *btreeLeafLookup) visitIndexedRow(rowID int64, name string, scratch *overflowReadScratch, visit func([]byte, bool) error) (bool, error) {
	var rowKey [8]byte
	binary.BigEndian.PutUint64(rowKey[:], uint64(rowID))
	found, err := lookup.visitValue(rowKey[:], scratch, visit)
	return checkedUniqueIndexRow(found, err, name, rowID)
}

// Close releases the retained leaves. Call it before closing the backend.
func (lookup *SequentialIndexBytesLookup) Close() {
	lookup.index.close()
	lookup.table.close()
	if lookup.table.readAhead != nil {
		*lookup.table.readAhead = pageReadWindow{}
	}
}

func (pb *PageBackend) lookupUniqueIndexRowBytesColumn(tableRoot, indexRoot PageID, indexName string, key []byte, column int, scratch *overflowReadScratch, visit func([]byte) error) (bool, error) {
	return pb.visitUniqueIndexRow(tableRoot, indexRoot, indexName, key, scratch, func(encoded []byte, owned bool) error {
		value, err := unmarshalRowBytesColumn(encoded, column, scratch == nil && !owned)
		if err != nil {
			return err
		}
		return visit(value)
	})
}

func (pb *PageBackend) visitUniqueIndexRow(tableRoot, indexRoot PageID, indexName string, key []byte, scratch *overflowReadScratch, visit func([]byte, bool) error) (bool, error) {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	if tableRoot == InvalidPageID || indexRoot == InvalidPageID {
		return false, nil
	}
	var rowID int64
	found, err := NewBTree(pb.pager, indexRoot).GetValue(key, func(value []byte) error {
		var err error
		rowID, err = uniqueIndexRowID(value, indexName)
		return err
	})
	if err != nil || !found {
		return found, err
	}
	var rowKey [8]byte
	binary.BigEndian.PutUint64(rowKey[:], uint64(rowID))
	found, err = NewBTree(pb.pager, tableRoot).getValueWithScratch(rowKey[:], scratch, visit)
	return checkedUniqueIndexRow(found, err, indexName, rowID)
}

func uniqueIndexRowID(value []byte, indexName string) (int64, error) {
	if len(value) != 12 || binary.BigEndian.Uint32(value[:4]) != 1 {
		return 0, fmt.Errorf("unique index %s has invalid row locator", indexName)
	}
	return int64(binary.BigEndian.Uint64(value[4:12])), nil
}

func checkedUniqueIndexRow(found bool, err error, indexName string, rowID int64) (bool, error) {
	if err != nil {
		return false, err
	}
	if !found {
		return false, fmt.Errorf("index %s refers to missing row %d", indexName, rowID)
	}
	return true, nil
}

// LookupUniqueIndexRowExistsByRoot follows a unique index locator and proves
// that its table row exists without reading the row value. It validates the
// same durable 12-byte locator used by typed lookups while avoiding overflow
// BLOB I/O for integrity checks that need reachability only.
func (pb *PageBackend) LookupUniqueIndexRowExistsByRoot(tableRoot, indexRoot PageID, indexName string, key []byte) (bool, error) {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	if tableRoot == InvalidPageID || indexRoot == InvalidPageID {
		return false, nil
	}
	var rowID int64
	found, err := NewBTree(pb.pager, indexRoot).GetValue(key, func(value []byte) error {
		var err error
		rowID, err = uniqueIndexRowID(value, indexName)
		return err
	})
	if err != nil || !found {
		return found, err
	}
	var rowKey [8]byte
	binary.BigEndian.PutUint64(rowKey[:], uint64(rowID))
	found, err = NewBTree(pb.pager, tableRoot).Contains(rowKey[:])
	return checkedUniqueIndexRow(found, err, indexName, rowID)
}

// VerifyUniqueIndexByRoot scans the table once and compares each unique
// index locator with the physical key of the row already being visited.
// Integer columns are decoded as int64. keyForRow may reuse its key buffer.
// Its read-only row view is valid for the duration of the callback.
func (pb *PageBackend) VerifyUniqueIndexByRoot(tableRoot, indexRoot PageID, indexName string, keyForRow func([]any) ([]byte, error)) (int64, error) {
	var rowBuf [8]any
	return pb.VerifyUniqueEncodedIndexByRoot(tableRoot, indexRoot, indexName, func(encoded []byte) ([]byte, error) {
		row, err := unmarshalRowInto(encoded, false, rowBuf[:0], true)
		if err != nil {
			return nil, err
		}
		return keyForRow(row)
	})
}

// VerifyUniqueEncodedIndexByRoot checks each table row's exact index locator.
// The decoder borrows the encoded row until it returns, and its key need only
// remain valid until the next decode.
func (pb *PageBackend) VerifyUniqueEncodedIndexByRoot(tableRoot, indexRoot PageID, indexName string, keyForRow func([]byte) ([]byte, error)) (int64, error) {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	if tableRoot == InvalidPageID || indexRoot == InvalidPageID {
		return 0, fmt.Errorf("index %s or its table has no root", indexName)
	}

	tableTree := NewBTree(pb.pager, tableRoot)
	lookup := btreeLeafLookup{tree: *NewBTree(pb.pager, indexRoot)}
	defer lookup.close()
	findLocator := func(key []byte) ([]byte, error) {
		slot, found, err := lookup.seek(key)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("index %s is missing a table key", indexName)
		}
		value, overflow, id, size := lookup.leaf.leafValueAt(slot)
		if overflow {
			return lookup.tree.readOverflow(id, size, value, nil)
		}
		return value, nil
	}

	var count int64
	var rowErr error
	overflowScratch := pb.pager.auditOverflowScratch()
	err := tableTree.scanRangeWithScratch(nil, nil, nil, &overflowScratch, func(rowKey, encoded []byte, _ bool) bool {
		key, err := keyForRow(encoded)
		if err != nil {
			rowErr = err
			return false
		}
		locator, err := findLocator(key)
		if err != nil {
			rowErr = err
			return false
		}
		if len(locator) != 12 || binary.BigEndian.Uint32(locator[:4]) != 1 {
			rowErr = fmt.Errorf("unique index %s has an invalid row locator", indexName)
			return false
		}
		if len(rowKey) != 8 || !bytes.Equal(locator[4:], rowKey) {
			rowErr = fmt.Errorf("unique index %s points to the wrong table row", indexName)
			return false
		}
		count++
		return true
	})
	if err != nil {
		return count, err
	}
	return count, rowErr
}

// ScanIndexRowsRange streams rows selected by an ordered composite index. It
// is the range counterpart to LookupIndexRows and deliberately invokes the
// callback per row so spatial windows do not materialize a whole tile band.
func (pb *PageBackend) ScanIndexRowsRange(tenant, table, indexName string, startKey, endKey []byte, fn func([]any) bool) error {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	entry, err := pb.catalog.GetEntry(tenant, table)
	if err != nil || entry == nil {
		return err
	}
	var index *IndexInfo
	for i := range entry.Indexes {
		if strings.EqualFold(entry.Indexes[i].Name, indexName) {
			index = &entry.Indexes[i]
			break
		}
	}
	if index == nil || index.RootPageID == InvalidPageID {
		return fmt.Errorf("range index %s is missing", indexName)
	}
	return pb.scanIndexRowsByRoot(entry.RootPageID, index.RootPageID, indexName, startKey, endKey, nil, nil, fn)
}

// ScanIndexBorrowedRowsSeekingByRoot scans a resolved index and reuses the
// row slice across callbacks. Decoded values can outlive the callback.
// Integer columns are decoded as int64. selectKey can seek before row lookup.
func (pb *PageBackend) ScanIndexBorrowedRowsSeekingByRoot(tableRoot, indexRoot PageID, indexName string, startKey, endKey []byte, selectKey func([]byte) ([]byte, bool), fn func([]any) bool) error {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	var rowBuffer [8]any
	return pb.scanIndexRowsByRoot(tableRoot, indexRoot, indexName, startKey, endKey, selectKey, rowBuffer[:0], fn)
}

func (pb *PageBackend) scanIndexRowsByRoot(tableRoot, indexRoot PageID, indexName string, startKey, endKey []byte, selectKey func([]byte) ([]byte, bool), rowBuffer []any, fn func([]any) bool) error {
	borrowRow := rowBuffer != nil
	return pb.scanIndexEncodedRowsByRoot(tableRoot, indexRoot, indexName, startKey, endKey, selectKey, func(encoded []byte, owned bool) (bool, error) {
		row, err := unmarshalRowInto(encoded, !owned, rowBuffer, borrowRow || pb.config.CompactIntegerRows)
		if err != nil {
			return false, err
		}
		if borrowRow {
			rowBuffer = row
		}
		return fn(row), nil
	})
}

// ScanIndexEncodedRowsSeekingByRoot visits encoded rows through a resolved
// index. The visitor may retain a row only when owned is true.
func (pb *PageBackend) ScanIndexEncodedRowsSeekingByRoot(tableRoot, indexRoot PageID, indexName string, startKey, endKey []byte, selectKey func([]byte) ([]byte, bool), visit func(encoded []byte, owned bool) (bool, error)) error {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	return pb.scanIndexEncodedRowsByRoot(tableRoot, indexRoot, indexName, startKey, endKey, selectKey, visit)
}

func (pb *PageBackend) scanIndexEncodedRowsByRoot(tableRoot, indexRoot PageID, indexName string, startKey, endKey []byte, selectKey func([]byte) ([]byte, bool), visit func([]byte, bool) (bool, error)) error {
	indexTree := NewBTree(pb.pager, indexRoot)
	lookup := btreeLeafLookup{tree: *NewBTree(pb.pager, tableRoot)}
	defer lookup.close()
	var scanErr error
	err := indexTree.scanRangeSeeking(startKey, endKey, selectKey, func(_ []byte, value []byte, _ bool) bool {
		ids, decodeErr := rowLocatorPayload(value)
		if decodeErr != nil {
			scanErr = decodeErr
			return false
		}
		for len(ids) != 0 {
			rowKey := ids[:8]
			ids = ids[8:]
			slot, found, getErr := lookup.seek(rowKey)
			if getErr != nil {
				scanErr = getErr
				return false
			}
			if !found {
				scanErr = fmt.Errorf("index %s refers to missing row %d", indexName, int64(binary.BigEndian.Uint64(rowKey)))
				return false
			}
			var keepGoing bool
			scanErr = lookup.tree.visitLeafValue(&lookup.leaf, slot, nil, func(encoded []byte, owned bool) error {
				var err error
				keepGoing, err = visit(encoded, owned)
				return err
			})
			if scanErr != nil || !keepGoing {
				return false
			}
		}
		return true
	})
	if scanErr != nil {
		return scanErr
	}
	return err
}

// ScanIndexRowsRangeBatch decodes at most limit table rows from an ordered
// secondary-index interval. It resumes at (resumeKey, skipAtResumeKey), where
// the skip count is necessary because one index key can point to many rows.
// Like ScanTableRowsBatch, it never invokes user code while pb.mu is held.
//
// A full batch may conservatively leave done false even at EOF. Calling it
// once more with the returned cursor establishes EOF without dropping rows.
func (pb *PageBackend) ScanIndexRowsRangeBatch(tenant, table, indexName string, startKey, endKey, resumeKey []byte, skipAtResumeKey, limit int) (rows [][]any, nextKey []byte, nextSkip int, done bool, err error) {
	return pb.ScanFilteredIndexRowsRangeBatch(tenant, table, indexName, startKey, endKey, resumeKey, skipAtResumeKey, limit, nil)
}

// IndexRange describes an inclusive interval. An immutable artifact can
// reuse resolved roots across batches. Other callers resolve names while
// holding the backend read lock. Seek may return a strictly greater lower
// bound, kept separate from the borrowed key, to skip reading a posting.
type IndexRange struct {
	Tenant, Table, IndexName string
	TableRoot, IndexRoot     PageID
	StartKey, EndKey         []byte
	Seek                     func([]byte) []byte
	include                  func([]byte) bool
}

// ScanFilteredIndexRowsRangeBatch applies an internal key predicate before
// following row locators. The predicate runs under the pager lock and must
// neither retain the key nor call back into the pager.
func (pb *PageBackend) ScanFilteredIndexRowsRangeBatch(tenant, table, indexName string, startKey, endKey, resumeKey []byte, skipAtResumeKey, limit int, include func([]byte) bool) (rows [][]any, nextKey []byte, nextSkip int, done bool, err error) {
	r := IndexRange{Tenant: tenant, Table: table, IndexName: indexName, StartKey: startKey, EndKey: endKey, include: include}
	return pb.ScanRangeRowsBatch(r, resumeKey, skipAtResumeKey, limit)
}

// ScanRangeRowsBatch resumes the range, returning up to limit table rows.
func (pb *PageBackend) ScanRangeRowsBatch(r IndexRange, resumeKey []byte, skipAtResumeKey, limit int) (rows [][]any, nextKey []byte, nextSkip int, done bool, err error) {
	nextKey, nextSkip, done, err = pb.scanFilteredIndexBatch(r, resumeKey, skipAtResumeKey, limit, func(lookup *btreeLeafLookup, rowKey []byte) error {
		var row []any
		found, err := lookup.visitValue(rowKey, nil, func(encoded []byte, owned bool) error {
			var err error
			row, err = pb.decodeRow(encoded, !owned)
			return err
		})
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("index %s refers to missing row %d", r.IndexName, int64(binary.BigEndian.Uint64(rowKey)))
		}
		if rows == nil {
			rows = make([][]any, 0, limit)
		}
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		return nil, nil, 0, false, err
	}
	return rows, nextKey, nextSkip, done, nil
}

// ScanFilteredIndexRowIDsBatch fills dst with physical row IDs without
// reading table pages. It has the same resume semantics as the row cursor.
func (pb *PageBackend) ScanFilteredIndexRowIDsBatch(tenant, table, indexName string, startKey, endKey, resumeKey []byte, skipAtResumeKey int, dst []int64, include func([]byte) bool) (ids []int64, nextKey []byte, nextSkip int, done bool, err error) {
	r := IndexRange{Tenant: tenant, Table: table, IndexName: indexName, StartKey: startKey, EndKey: endKey, include: include}
	return pb.ScanRangeIDsBatch(r, resumeKey, skipAtResumeKey, dst)
}

// ScanRangeIDsBatch resumes the range, filling dst without reading table pages.
func (pb *PageBackend) ScanRangeIDsBatch(r IndexRange, resumeKey []byte, skipAtResumeKey int, dst []int64) (ids []int64, nextKey []byte, nextSkip int, done bool, err error) {
	ids = dst[:0]
	nextKey, nextSkip, done, err = pb.scanFilteredIndexBatch(r, resumeKey, skipAtResumeKey, len(dst), func(_ *btreeLeafLookup, rowKey []byte) error {
		ids = append(ids, int64(binary.BigEndian.Uint64(rowKey)))
		return nil
	})
	if err != nil {
		return nil, nil, 0, false, err
	}
	return ids, nextKey, nextSkip, done, nil
}

func (pb *PageBackend) scanFilteredIndexBatch(r IndexRange, resumeKey []byte, skipAtResumeKey, limit int, visit func(*btreeLeafLookup, []byte) error) (nextKey []byte, nextSkip int, done bool, err error) {
	if limit <= 0 {
		return nil, 0, false, fmt.Errorf("scan index batch limit must be positive")
	}
	if skipAtResumeKey < 0 {
		return nil, 0, false, fmt.Errorf("scan index batch resume skip must not be negative")
	}
	pb.mu.RLock()
	defer pb.mu.RUnlock()

	if r.IndexRoot == InvalidPageID {
		entry, err := pb.catalog.GetEntry(r.Tenant, r.Table)
		if err != nil {
			return nil, 0, false, err
		}
		if entry == nil {
			return nil, 0, false, fmt.Errorf("scan index rows: no such table %s/%s", r.Tenant, r.Table)
		}
		r.TableRoot = entry.RootPageID
		for i := range entry.Indexes {
			if strings.EqualFold(entry.Indexes[i].Name, r.IndexName) {
				r.IndexRoot = entry.Indexes[i].RootPageID
				break
			}
		}
		if r.IndexRoot == InvalidPageID {
			return nil, 0, false, fmt.Errorf("range index %s is missing", r.IndexName)
		}
	}

	start := r.StartKey
	resuming := len(resumeKey) > 0
	if resuming {
		start = resumeKey
	}
	indexTree := NewBTree(pb.pager, r.IndexRoot)
	lookup := btreeLeafLookup{tree: *NewBTree(pb.pager, r.TableRoot)}
	defer lookup.close()
	var scanErr error
	full := false
	visited := 0
	emitted := 0
	var selectKey func([]byte) ([]byte, bool)
	if r.Seek != nil || r.include != nil {
		selectKey = func(key []byte) ([]byte, bool) {
			// Yield between batches even if no posting qualifies.
			const maxBatchKeys = 1024
			if visited == maxBatchKeys {
				nextKey = bytes.Clone(key)
				full = true
				return nil, true
			}
			visited++
			if r.Seek != nil {
				return r.Seek(key), false
			}
			return nil, false
		}
	}
	err = indexTree.scanRangeSeeking(start, r.EndKey, selectKey, func(key, value []byte, _ bool) bool {
		if r.include != nil && !r.include(key) {
			return true
		}
		ids, decodeErr := rowLocatorPayload(value)
		if decodeErr != nil {
			scanErr = decodeErr
			return false
		}
		rowStart := 0
		if resuming && bytes.Equal(key, resumeKey) {
			rowStart = skipAtResumeKey
		}
		// Read row keys directly from the posting, starting at the resume
		// position. Unselected locators need no decoded slice.
		for rowPos := rowStart; rowPos < len(ids)/8; rowPos++ {
			rowKey := ids[rowPos*8 : rowPos*8+8]
			if scanErr = visit(&lookup, rowKey); scanErr != nil {
				return false
			}
			emitted++
			if emitted == limit {
				nextKey = append(nextKey[:0], key...)
				nextSkip = rowPos + 1
				full = true
				return false
			}
		}
		return true
	})
	if scanErr != nil {
		return nil, 0, false, scanErr
	}
	if err != nil {
		return nil, 0, false, err
	}
	return nextKey, nextSkip, !full, nil
}

func (pb *PageBackend) lookupIndexRowsLocked(tableRoot, indexRoot PageID, indexName string, key []byte) ([][]any, bool, error) {
	var rowIDs []int64
	found, err := NewBTree(pb.pager, indexRoot).GetValue(key, func(value []byte) error {
		var decodeErr error
		rowIDs, decodeErr = unmarshalRowIDs(value)
		return decodeErr
	})
	if err != nil {
		return nil, false, err
	}
	if !found {
		// The physical index exists and completed the negative lookup. Return
		// a handled empty result so callers never fall back to a table scan.
		return [][]any{}, true, nil
	}
	rows := make([][]any, 0, len(rowIDs))
	rowsTree := NewBTree(pb.pager, tableRoot)
	for _, rowID := range rowIDs {
		var row []any
		found, err := rowsTree.getValue(RowKey(rowID), func(encoded []byte, owned bool) error {
			var decodeErr error
			row, decodeErr = pb.decodeRow(encoded, !owned)
			return decodeErr
		})
		if err != nil {
			return nil, false, err
		}
		if !found {
			return nil, false, fmt.Errorf("index %s refers to missing row %d", indexName, rowID)
		}
		rows = append(rows, row)
	}
	return rows, true, nil
}

// TableEntry returns table and index metadata without scanning row pages.
func (pb *PageBackend) TableEntry(tenant, table string) (*CatalogEntry, error) {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	return pb.catalog.GetEntry(tenant, table)
}

func appendRowIDs(buf []byte, ids []int) []byte {
	buf = slices.Grow(buf, 4+8*len(ids))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(ids)))
	for _, id := range ids {
		buf = binary.BigEndian.AppendUint64(buf, uint64(id))
	}
	return buf
}

func unmarshalRowIDs(data []byte) ([]int64, error) {
	payload, err := rowLocatorPayload(data)
	if err != nil {
		return nil, err
	}
	ids := make([]int64, len(payload)/8)
	for i := range ids {
		ids[i] = int64(binary.BigEndian.Uint64(payload[i*8:]))
	}
	return ids, nil
}

var (
	errShortRowLocator   = errors.New("short row locator")
	errInvalidRowLocator = errors.New("invalid row locator length")
)

// rowLocatorPayload validates the count and returns borrowed keys. Both table
// row keys and secondary-index locators use the same big-endian encoding.
func rowLocatorPayload(data []byte) ([]byte, error) {
	if len(data) < 4 {
		return nil, errShortRowLocator
	}
	n := int(binary.BigEndian.Uint32(data[:4]))
	payload := data[4:]
	if n < 1 || len(payload)%8 != 0 || n != len(payload)/8 {
		return nil, errInvalidRowLocator
	}
	return payload, nil
}

func cloneIndexInfos(in []IndexInfo) []IndexInfo {
	out := make([]IndexInfo, len(in))
	for i, index := range in {
		out[i] = index
		out[i].Columns = append([]string(nil), index.Columns...)
		out[i].Entries = nil
		if index.SequenceStart != nil {
			start := *index.SequenceStart
			out[i].SequenceStart = &start
		}
	}
	return out
}

// DeleteTable removes a table from the catalog and frees its pages.
func (pb *PageBackend) DeleteTable(tenant, name string) error {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	// Look up the table first so we can free its B+Tree pages.
	entry, _ := pb.catalog.GetEntry(tenant, name)

	txID, err := pb.pager.BeginTx()
	if err != nil {
		return err
	}

	// Free the table's B+Tree (all internal, leaf, and overflow pages).
	if entry != nil {
		bt := NewBTree(pb.pager, entry.RootPageID)
		bt.FreeAllPages()
	}

	if err := pb.catalog.DeleteEntry(txID, tenant, name); err != nil {
		_ = pb.pager.AbortTx(txID)
		return err
	}
	return pb.pager.CommitTx(txID)
}

// ListTableNames returns all table names for a tenant.
func (pb *PageBackend) ListTableNames(tenant string) ([]string, error) {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	return pb.catalog.ListTables(tenant)
}

// TableExists reports whether a table exists in the catalog.
func (pb *PageBackend) TableExists(tenant, name string) bool {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	entry, _ := pb.catalog.GetEntry(tenant, name)
	return entry != nil
}

// Sync performs a checkpoint.
func (pb *PageBackend) Sync() error {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	return pb.syncLocked()
}

func (pb *PageBackend) syncLocked() error {
	pb.syncCount.Add(1)
	return pb.pager.Checkpoint()
}

// Close performs a final checkpoint and closes all files.
func (pb *PageBackend) Close() error {
	pb.mu.Lock()
	defer pb.mu.Unlock()
	if pb.closed {
		return nil
	}
	pb.closed = true
	return pb.pager.Close()
}

// Pager returns the underlying pager (for inspection tools).
func (pb *PageBackend) Pager() *Pager { return pb.pager }

// Stats returns operational statistics.
func (pb *PageBackend) Stats() PageBackendStats {
	sb := pb.pager.Superblock()
	cache := pb.pager.CacheStats()
	return PageBackendStats{
		IOProfile:        pb.pager.profile,
		RowRouteBytes:    pb.pager.routes.bytes(),
		PageSize:         int(sb.PageSize),
		PageCount:        sb.PageCount,
		FreePages:        pb.pager.freeMgr.Count(),
		CheckpointLSN:    sb.CheckpointLSN,
		NextTxID:         sb.NextTxID,
		SyncCount:        pb.syncCount.Load(),
		LoadCount:        pb.loadCount.Load(),
		PageReads:        cache.PageReads,
		ReadCalls:        cache.ReadCalls,
		CheckpointWrites: cache.CheckpointWrites,
		CacheHits:        cache.CacheHits,
		CacheMisses:      cache.CacheMisses,
		CachedPages:      cache.CachedPages,
		PinnedPages:      cache.PinnedPages,
		TransientPages:   cache.TransientPages,
		TransientFrames:  cache.TransientFrames,
		MaxCachePages:    cache.MaxPages,
		DBPath:           pb.config.Path,
		WALPath:          pb.config.Path + ".wal",
	}
}

// RowRouteBudget reserves room for future misses within the backend limit.
func (pb *PageBackend) RowRouteBudget() int64 {
	return int64(len(pb.pager.routes.buckets)) * (bucketBytes + pointerBytes)
}

// PageBackendStats holds operational metrics.
type PageBackendStats struct {
	RowRouteBytes    int64
	IOProfile        IOProfile
	ReadCalls        int64
	CheckpointWrites int64
	PageSize         int
	PageCount        uint64
	FreePages        int
	CheckpointLSN    LSN
	NextTxID         TxID
	SyncCount        int64
	LoadCount        int64
	PageReads        int64
	CacheHits        int64
	CacheMisses      int64
	CachedPages      int
	PinnedPages      int
	TransientPages   int
	TransientFrames  int
	MaxCachePages    int
	DBPath           string
	WALPath          string
}

// DBPath returns the database file path.
func (pb *PageBackend) DBPath() string {
	return filepath.Clean(pb.config.Path)
}

// MaxCachePages reports the strict page-cache capacity used by this backend.
func (pb *PageBackend) MaxCachePages() int {
	return pb.pager.pool.maxPages
}
