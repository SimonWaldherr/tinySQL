package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/SimonWaldherr/tinySQL/internal/storage/pager"
)

// PagedIndexBackend adapts the pager B+Tree format to StorageBackend. Unlike
// ModeIndex's legacy GOB table files, it persists table rows and materialized
// secondary indexes in distinct B+Trees. Exact seeks can therefore read an
// index key, its row locator and only the requested rows/BLOBs.
//
// It is deliberately a separate mode: existing ModeIndex directories retain
// their GOB compatibility, while published `paged_index` artifacts have an
// explicit format boundary and can be opened safely read-only.
type PagedIndexBackend struct {
	// At most one idle encoding buffer per database. Concurrent appends
	// own separate scratch until the pager has consumed their keys.
	appendScratch atomic.Pointer[appendKeyBuffer]

	page             *pager.PageBackend
	path             string
	memoryLimitBytes int64
	readOnly         atomic.Bool
	immutable        bool // opened with a physically read-only pager

	// metadata caches index roots and the catalog schema. Only SQL callers
	// that request a schema need to construct a Table.
	metadataMu sync.RWMutex
	metadata   map[tableKey]*pagedIndexTableMetadata

	// pool caches whole *Table objects (rows included) loaded via LoadTable,
	// as a bounded, evictable lease — mirroring HybridBackend's BufferPool.
	// Without it, a mutation made in place on the *Table DB.Get returns for
	// this evictable storage mode (see DB.backendTablesEvictable) would be
	// invisible to both a later LoadTable in the same process (LoadTable
	// used to always decode a fresh copy from the pager) and to DB.Sync.
	pool *BufferPool

	// versions tracks the version at last load/save per tenant+table,
	// mirroring DiskBackend.versions, so IsDirty can tell whether a pooled
	// table needs to be re-saved.
	versionsMu sync.Mutex
	versions   map[tableKey]int
}

type pagedIndexTableMetadata struct {
	tableRoot pager.PageID
	rowCount  int64
	width     int
	hasUnique bool
	locators  map[string]*PagedIndexLocator
	schema    sync.Once
	entry     *pager.CatalogEntry // owned by schema.Do until converted to table
	table     *Table
}

const pagedIndexFilename = "tinysql.pages"

// IOProfile selects per-open I/O tuning for ModePagedIndex.
type IOProfile = pager.IOProfile

const (
	IOProfileAuto    = pager.IOProfileAuto
	IOProfileDefault = pager.IOProfileDefault
	IOProfileHDD     = pager.IOProfileHDD
	IOProfileSSD     = pager.IOProfileSSD
	IOProfileNVMe    = pager.IOProfileNVMe
	IOProfileNetwork = pager.IOProfileNetwork
)

func ParseIOProfile(raw string) (IOProfile, error) {
	return pager.ParseIOProfile(raw)
}

func NewPagedIndexBackend(dir string, maxMemoryBytes int64, readOnly bool) (*PagedIndexBackend, error) {
	return newPagedIndexBackend(StorageConfig{Path: dir, MaxMemoryBytes: maxMemoryBytes, ReadOnly: readOnly}, 0)
}

func newPagedIndexBackend(cfg StorageConfig, artifactPageSize int) (*PagedIndexBackend, error) {
	dir, readOnly := cfg.Path, cfg.ReadOnly
	if readOnly {
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			if err == nil {
				err = fmt.Errorf("not a directory")
			}
			return nil, fmt.Errorf("read-only paged index requires existing directory %q: %w", dir, err)
		}
	} else if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, pagedIndexFilename)
	maxMemoryBytes := normalizePagedIndexMemoryLimit(cfg.MaxMemoryBytes)
	// The page cache and table-object pool are separate residents. Splitting
	// the caller's budget here makes MaxMemoryBytes a backend-wide limit rather
	// than allowing each cache to consume the full amount independently.
	pageBudget, poolBudget := splitPagedIndexMemoryBudget(maxMemoryBytes)
	artifactBuild := artifactPageSize != 0
	if artifactBuild {
		// Private imports append rows in batches and flush each batch. Keep
		// the active B-tree paths without holding a serving-sized cache of
		// older payload pages until the artifact is closed.
		pageBudget = min(pageBudget, 8<<20)
	}
	var routeBudget int64
	if readOnly && poolBudget >= 64<<10 {
		routeBudget = min(poolBudget/4, 2<<20)
	}
	pb, err := pager.NewPageBackend(pager.PageBackendConfig{
		RowRouteBytes:      routeBudget,
		Path:               path,
		PageSize:           artifactPageSize,
		MaxCacheBytes:      pageBudget,
		IOProfile:          cfg.IOProfile,
		ReadOnly:           readOnly,
		CompactAppendRows:  artifactBuild,
		CompactIntegerRows: cfg.CompactIntegerRows,
		ArtifactBuild:      artifactBuild,
	})
	if err != nil {
		if readOnly && errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("read-only paged index requires published artifact %q: %w", path, err)
		}
		return nil, err
	}
	// A larger on-disk page may raise the minimum for the pager's one frame.
	maxMemoryBytes = max(maxMemoryBytes, int64(pb.Pager().PageSize())+poolBudget)
	poolBudget -= pb.RowRouteBudget()
	pool := NewBufferPool(&MemoryPolicy{
		MaxMemoryBytes:      poolBudget,
		Strategy:            StrategyLRU,
		EvictionThreshold:   0.85,
		EnableEviction:      true,
		EvictionBatchSize:   5,
		TrackAccessPatterns: true,
	})
	b := &PagedIndexBackend{
		page:             pb,
		immutable:        readOnly,
		path:             path,
		memoryLimitBytes: maxMemoryBytes,
		metadata:         make(map[tableKey]*pagedIndexTableMetadata),
		pool:             pool,
		versions:         make(map[tableKey]int),
	}
	// A pool eviction (triggered from within LoadTable on an unrelated
	// table) must not silently drop a dirty table that was mutated in place
	// after being loaded — see the DB.Get doc comment on the query-scoped
	// lease. Save it first, going straight to the pager (not through
	// PagedIndexBackend.SaveTable, which would call pool.Put and deadlock:
	// this callback runs with the pool's own lock already held).
	pool.SetEvictionSaver(func(tenant, name string, t *Table) bool {
		if b.IsDirty(tenant, name, t.Version) {
			if err := b.saveToPager(tenant, t); err != nil {
				log.Printf("warning: flush-before-evict failed for paged index %s/%s: %v", tenant, name, err)
			}
		}
		return true
	})
	b.readOnly.Store(readOnly)
	return b, nil
}

func splitPagedIndexMemoryBudget(maxMemoryBytes int64) (pageBudget, poolBudget int64) {
	maxMemoryBytes = normalizePagedIndexMemoryLimit(maxMemoryBytes)
	// Point and range access use the pager directly; table objects are only a
	// compatibility cache for callers that explicitly load whole tables.
	pageBudget = maxMemoryBytes * 3 / 4
	poolBudget = maxMemoryBytes - pageBudget
	if pageBudget < pager.DefaultPageSize {
		pageBudget = pager.DefaultPageSize
	}
	if poolBudget < pager.DefaultPageSize {
		poolBudget = pager.DefaultPageSize
	}
	return pageBudget, poolBudget
}

func normalizePagedIndexMemoryLimit(maxMemoryBytes int64) int64 {
	if maxMemoryBytes <= 0 {
		return 64 * 1024 * 1024
	}
	// A pager frame and a compatibility table-pool floor are both required.
	// Report this effective bound rather than claiming an impossible smaller
	// budget to callers and BackendStats observers.
	minimum := int64(2 * pager.DefaultPageSize)
	if maxMemoryBytes < minimum {
		return minimum
	}
	return maxMemoryBytes
}

func (b *PagedIndexBackend) LoadTable(tenant, name string) (*Table, error) {
	tn := strings.ToLower(tenant)
	lc := strings.ToLower(name)
	if t, ok := b.pool.Get(tn, lc); ok {
		return t, nil
	}

	td, err := b.page.LoadTable(tenant, name)
	if err != nil || td == nil {
		return nil, err
	}
	t := NewTable(td.Name, pagerColumnsToStorage(td.Columns), td.IsTemp)
	t.Rows = td.Rows
	t.Version = td.Version
	t.structVersion = td.StructVersion
	t.AutoIncrementLast = td.AutoIncrementLast
	if len(td.FTSIndexes) > 0 {
		if err := json.Unmarshal(td.FTSIndexes, &t.FTSIndexes); err != nil {
			return nil, fmt.Errorf("decode paged FTS indexes for %s.%s: %w", tenant, name, err)
		}
	}
	if len(td.VectorIndexes) > 0 {
		if err := json.Unmarshal(td.VectorIndexes, &t.VectorIndexes); err != nil {
			return nil, fmt.Errorf("decode paged vector indexes for %s.%s: %w", tenant, name, err)
		}
	}
	for _, index := range td.Indexes {
		if err := t.CreateSecondaryIndex(index.Name, index.Columns, index.Unique); err != nil {
			return nil, fmt.Errorf("rebuild paged index %s: %w", index.Name, err)
		}
	}

	b.versionsMu.Lock()
	b.versions[pagedMetadataKey(tenant, name)] = t.Version
	b.versionsMu.Unlock()

	if err := b.pool.Put(tn, lc, t); err != nil {
		// Can't fit in the bounded pool (e.g. memory limit without room to
		// evict). Still return the table; it just won't be cached, and a
		// mutation made on it is durable only via an explicit SaveTable/Put.
		_ = err
	}

	return t, nil
}

// saveToPager writes t to the underlying pager and records the saved
// version, without touching the table-object pool. Used by both SaveTable
// (which additionally refreshes the pool entry) and the pool's
// eviction-saver callback (which must not call back into the pool).
func (b *PagedIndexBackend) saveToPager(tenant string, t *Table) error {
	if b.IsReadOnly() {
		return ErrReadOnlyStorage
	}
	ftsIndexes, err := json.Marshal(t.snapshotFTSIndexes())
	if err != nil {
		return fmt.Errorf("encode paged FTS indexes for %s.%s: %w", tenant, t.Name, err)
	}
	vectorIndexes, err := json.Marshal(t.snapshotVectorIndexes())
	if err != nil {
		return fmt.Errorf("encode paged vector indexes for %s.%s: %w", tenant, t.Name, err)
	}
	td := &pager.TableData{
		Name:              t.Name,
		Columns:           storageColumnsToPager(t.Cols),
		Rows:              t.Rows,
		IsTemp:            t.IsTemp,
		Version:           t.Version,
		StructVersion:     t.structVersion,
		AutoIncrementLast: t.AutoIncrementLast,
		FTSIndexes:        ftsIndexes,
		VectorIndexes:     vectorIndexes,
		Indexes:           make([]pager.IndexInfo, 0, len(t.Indexes)),
	}
	for _, index := range t.Indexes {
		// This Entries slice becomes the physical B+Tree index pages the
		// pager builds below (see pb.pager.SaveTable), not just compatibility
		// metadata -- so it must reflect the live skip list right now, not
		// whatever Entries held after the last materialize.
		index.materialize()
		td.Indexes = append(td.Indexes, pager.IndexInfo{
			Name:    index.Name,
			Columns: append([]string(nil), index.Columns...),
			Unique:  index.Unique,
			Entries: indexEntriesToPager(index.Entries),
		})
	}
	if err := b.page.SaveTable(tenant, td); err != nil {
		return err
	}
	b.dropMetadata(tenant, t.Name)
	b.versionsMu.Lock()
	b.versions[pagedMetadataKey(tenant, t.Name)] = t.Version
	b.versionsMu.Unlock()
	return nil
}

func (b *PagedIndexBackend) SaveTable(tenant string, t *Table) error {
	if err := b.saveToPager(tenant, t); err != nil {
		return err
	}
	tn := strings.ToLower(tenant)
	lc := strings.ToLower(t.Name)
	if err := b.pool.Put(tn, lc, t); err != nil {
		// The pager write above is durable; cache admission is an optional
		// optimization for compatibility callers that explicitly SaveTable a
		// table larger than the serving budget. Bounded MBTiles builds use
		// AppendRows and never rely on this cache admission path.
		log.Printf("info: paged index cache admission skipped for %s/%s: %v", tn, lc, err)
	}
	return nil
}

// AppendRows adds rows and index keys to an existing table's B+Trees.
// Working memory includes the new batch and, for non-unique indexes, the
// largest posting list being extended. Existing table rows stay on disk.
func (b *PagedIndexBackend) AppendRows(tenant, name string, newRows [][]any, newIndexKeys map[string][][]byte) (int64, error) {
	if b.IsReadOnly() {
		return 0, ErrReadOnlyStorage
	}
	firstRowID, err := b.page.AppendRows(tenant, name, newRows, newIndexKeys)
	if err != nil {
		return 0, err
	}
	// The table root and index roots just changed on disk. Drop the cheap
	// locator cache (LookupIndexRows would otherwise keep resolving against a
	// stale root) and any pooled *Table, whose Rows/Version would otherwise
	// be stale for a caller that later does a plain Get. The next Get/Put
	// reloads fresh from disk and repopulates both.
	b.dropMetadata(tenant, name)
	tn := strings.ToLower(tenant)
	lc := strings.ToLower(name)
	b.pool.Remove(tn, lc)
	b.versionsMu.Lock()
	delete(b.versions, pagedMetadataKey(tenant, name))
	b.versionsMu.Unlock()
	return firstRowID, nil
}

// ScanRows streams a table's rows to fn without materializing all of them at
// once -- see pager.PageBackend.ScanTableRows. This bypasses both LoadTable
// and the table-object pool entirely: a caller using it wants to read a
// table that may be far larger than the pool's memory budget, so pooling it
// (or any part of it) would defeat the point.
func (b *PagedIndexBackend) ScanRows(tenant, name string, fn func(row []any) bool) error {
	return b.page.ScanTableRows(tenant, name, fn)
}

// IsDirty reports whether name's in-memory version has diverged from the
// version last saved to the pager. Satisfies the dirtyTracker interface.
func (b *PagedIndexBackend) IsDirty(tenant, name string, currentVersion int) bool {
	b.versionsMu.Lock()
	defer b.versionsMu.Unlock()
	if v, ok := b.versions[pagedMetadataKey(tenant, name)]; ok {
		return currentVersion != v
	}
	return true // unknown -> assume dirty
}

// PooledTables returns every table currently resident in the table-object
// pool, satisfying the pooledTableSource interface. DB.Sync/DB.Close use
// this to find and flush a table that DB.Get loaded lazily for
// ModePagedIndex without registering it in DB.tenants.
func (b *PagedIndexBackend) PooledTables() []PooledTableRef {
	entries := b.pool.Snapshot()
	out := make([]PooledTableRef, 0, len(entries))
	for _, e := range entries {
		out = append(out, PooledTableRef{Tenant: e.Tenant, Table: e.Table})
	}
	return out
}

func (b *PagedIndexBackend) DeleteTable(tenant, name string) error {
	if b.IsReadOnly() {
		return ErrReadOnlyStorage
	}
	if err := b.page.DeleteTable(tenant, name); err != nil {
		return err
	}
	b.dropMetadata(tenant, name)
	b.pool.Remove(strings.ToLower(tenant), strings.ToLower(name))
	b.versionsMu.Lock()
	delete(b.versions, pagedMetadataKey(tenant, name))
	b.versionsMu.Unlock()
	return nil
}

func (b *PagedIndexBackend) ListTableNames(tenant string) ([]string, error) {
	return b.page.ListTableNames(tenant)
}

func (b *PagedIndexBackend) TableExists(tenant, name string) bool {
	return b.page.TableExists(tenant, name)
}

func (b *PagedIndexBackend) Sync() error {
	if b.IsReadOnly() {
		return nil
	}
	return b.page.Sync()
}

func (b *PagedIndexBackend) Close() error {
	b.appendScratch.Store(nil)
	return b.page.Close()
}

func (b *PagedIndexBackend) Mode() StorageMode         { return ModePagedIndex }
func (b *PagedIndexBackend) SetReadOnly(readOnly bool) { b.readOnly.Store(readOnly) }
func (b *PagedIndexBackend) IsReadOnly() bool          { return b != nil && b.readOnly.Load() }

func (b *PagedIndexBackend) Stats() BackendStats {
	stats := b.page.Stats()
	info, _ := os.Stat(b.path)
	var size int64
	if info != nil {
		size = info.Size()
	}
	var hitRate float64
	if total := stats.CacheHits + stats.CacheMisses; total > 0 {
		hitRate = float64(stats.CacheHits) / float64(total)
	}
	return BackendStats{
		Mode:            ModePagedIndex,
		IOProfile:       stats.IOProfile,
		DiskUsedBytes:   size,
		MemoryUsedBytes: int64(stats.CachedPages+stats.TransientFrames)*int64(stats.PageSize) + b.pool.GetMemoryUsage() + stats.RowRouteBytes,
		// MaxMemoryBytes is a backend-wide budget shared by the pager and the
		// compatibility table pool. The page cache is intentionally only one
		// portion of it, so reporting its rounded page capacity here would make
		// operational metrics contradict the caller's configured bound.
		MemoryLimitBytes: b.memoryLimitBytes,
		CacheHitRate:     hitRate,
		SyncCount:        stats.SyncCount,
		LoadCount:        stats.LoadCount,
		PageReads:        stats.PageReads,
		ReadCalls:        stats.ReadCalls,
		CheckpointWrites: stats.CheckpointWrites,
		CacheHits:        stats.CacheHits,
		CacheMisses:      stats.CacheMisses,
		CachedPages:      stats.CachedPages,
		PinnedPages:      stats.PinnedPages,
		TransientPages:   stats.TransientPages,
		TransientFrames:  stats.TransientFrames,
		MaxCachePages:    stats.MaxCachePages,
	}
}

// IndexMetadata creates a schema-only Table with physical index metadata. It
// is a cheap operation (catalog B+Tree only) and lets the SQL planner choose a
// page index before calling LoadTable.
func (b *PagedIndexBackend) IndexMetadata(tenant, name string) (*Table, error) {
	metadata, err := b.indexCatalog(tenant, name)
	if err != nil || metadata == nil {
		return nil, err
	}
	metadata.schema.Do(func() {
		entry := metadata.entry
		t := NewTable(entry.Table, pagerCatalogColumnsToStorage(entry.Columns), false)
		t.Version = entry.Version
		t.structVersion = entry.StructVersion
		t.AutoIncrementLast = entry.AutoIncrementLast
		if len(entry.FTSIndexes) > 0 {
			_ = json.Unmarshal(entry.FTSIndexes, &t.FTSIndexes)
		}
		if len(entry.VectorIndexes) > 0 {
			_ = json.Unmarshal(entry.VectorIndexes, &t.VectorIndexes)
		}
		for _, index := range entry.Indexes {
			if b.IsReadOnly() && !index.Unique && index.IndexedRows != entry.RowCount {
				// An older fast append may have left this index incomplete.
				// Keep the physical scan eligible without risking false misses.
				continue
			}
			t.Indexes[strings.ToLower(index.Name)] = &SecondaryIndex{
				Name:    index.Name,
				Columns: index.Columns,
				Unique:  index.Unique,
			}
		}
		metadata.table = t
		metadata.entry = nil
	})
	return metadata.table, nil
}

func (b *PagedIndexBackend) indexCatalog(tenant, name string) (*pagedIndexTableMetadata, error) {
	key := pagedMetadataKey(tenant, name)
	b.metadataMu.RLock()
	cached := b.metadata[key]
	b.metadataMu.RUnlock()
	if cached != nil {
		return cached, nil
	}
	entry, err := b.page.TableEntry(tenant, name)
	if err != nil || entry == nil {
		return nil, err
	}
	metadata := &pagedIndexTableMetadata{
		tableRoot: entry.RootPageID,
		rowCount:  entry.RowCount,
		width:     len(entry.Columns),
		locators:  make(map[string]*PagedIndexLocator, len(entry.Indexes)),
		entry:     entry,
	}
	for _, index := range entry.Indexes {
		metadata.hasUnique = metadata.hasUnique || index.Unique
		if index.RootPageID != pager.InvalidPageID {
			locator := &PagedIndexLocator{
				page: b.page, tableRoot: entry.RootPageID, indexRoot: index.RootPageID, indexName: index.Name,
			}
			if b.immutable && index.Unique && len(index.Columns) == 1 && index.SequenceStart != nil &&
				entry.RowCount > 0 && entry.RowCount == index.IndexedRows && *index.SequenceStart <= math.MaxInt64-(entry.RowCount-1) {
				locator.firstKey, locator.sequenceLength = *index.SequenceStart, entry.RowCount
			}
			metadata.locators[strings.ToLower(index.Name)] = locator
		}
	}
	b.metadataMu.Lock()
	if existing := b.metadata[key]; existing != nil {
		b.metadataMu.Unlock()
		return existing, nil
	}
	b.metadata[key] = metadata
	b.metadataMu.Unlock()
	return metadata, nil
}

// TableRowCount reports the row count recorded in the catalog of an immutable
// artifact. It does not open the table tree or materialize the schema.
func (b *PagedIndexBackend) TableRowCount(tenant, name string) (int64, error) {
	if !b.IsReadOnly() {
		return 0, fmt.Errorf("catalog row count requires read-only storage")
	}
	meta, err := b.indexCatalog(tenant, name)
	if err != nil {
		return 0, err
	}
	if meta == nil {
		return 0, fmt.Errorf("count rows: no such table %s/%s", tenant, name)
	}
	return meta.rowCount, nil
}

// ScanProjectedRows visits physical rows in order. A nil mask selects all
// columns. Unselected columns and absent trailing fields are nil. The visitor
// may stop by returning false and must not reenter the pager. To retain data
// beyond the callback, clone the row and any []byte or []float64 cells.
func (b *PagedIndexBackend) ScanProjectedRows(ctx context.Context, tenant, name string, columns []bool, visit func(int, []any) (bool, error)) error {
	return b.ScanProjectedRowsFrom(ctx, tenant, name, 0, columns, visit)
}

// ScanFilteredRows defers decoding selected values outside filterColumns
// until filter accepts the row. Both callbacks borrow the same row.
func (b *PagedIndexBackend) ScanFilteredRows(ctx context.Context, tenant, name string, columns, filterColumns []bool, filter func([]any) (bool, error), visit func(int, []any) (bool, error)) error {
	return b.visitProjectedRows(ctx, tenant, name, pager.RowProjection{
		Columns: columns, FilterColumns: filterColumns, Filter: filter,
	}, visit)
}

// ScanProjectedRowsFrom seeks to the first physical ID at or above firstID.
// A stream can resume at the previous ID plus one without decoding it again.
func (b *PagedIndexBackend) ScanProjectedRowsFrom(ctx context.Context, tenant, name string, firstID int, columns []bool, visit func(int, []any) (bool, error)) error {
	return b.visitProjectedRows(ctx, tenant, name, pager.RowProjection{FirstID: firstID, Columns: columns}, visit)
}

// ScanRowInterval seeks once and follows neighboring leaves. The caller
// stops the scan at the last requested row, even across fragmented pages.
func (b *PagedIndexBackend) ScanRowInterval(ctx context.Context, tenant, name string, first, count int, columns []bool, visit func(int, []any) (bool, error)) error {
	return b.visitProjectedRows(ctx, tenant, name, pager.RowProjection{FirstID: first, RowLimit: count, Columns: columns}, visit)
}

// VisitProjectedRows follows physical IDs in caller order, including repeated
// IDs. An empty list selects no rows. Values have the same lifetime as in
// ScanProjectedRows.
func (b *PagedIndexBackend) VisitProjectedRows(ctx context.Context, tenant, name string, ids []int64, columns []bool, visit func(int, []any) (bool, error)) error {
	if ids == nil {
		ids = []int64{}
	}
	return b.visitProjectedRows(ctx, tenant, name, pager.RowProjection{RowIDs: ids, Columns: columns}, visit)
}

// VisitStoredRows is like VisitProjectedRows but preserves the width of
// older rows so callers can distinguish missing columns from stored NULLs.
func (b *PagedIndexBackend) VisitStoredRows(ctx context.Context, tenant, name string, ids []int64, columns []bool, visit func(int, []any) (bool, error)) error {
	if ids == nil {
		ids = []int64{}
	}
	return b.visitProjectedRows(ctx, tenant, name, pager.RowProjection{RowIDs: ids, Columns: columns, PreserveWidth: true}, visit)
}

func (b *PagedIndexBackend) visitProjectedRows(ctx context.Context, tenant, name string, scan pager.RowProjection, visit func(int, []any) (bool, error)) error {
	if !b.IsReadOnly() {
		return fmt.Errorf("projected scan requires read-only storage")
	}
	meta, err := b.indexCatalog(tenant, name)
	if err != nil {
		return err
	}
	if meta == nil {
		return fmt.Errorf("scan rows: no such table %s/%s", tenant, name)
	}
	scan.Root, scan.Width, scan.HasUnique = meta.tableRoot, meta.width, meta.hasUnique
	return b.page.ScanProjectedRows(ctx, scan, visit)
}

type VectorScanFilter = pager.VectorScanFilter
type VectorPredicate = pager.VectorPredicate

// ResolveUniqueValues returns distinct physical positions in table order.
// The locator must refer to a single-column unique index.
func (locator *PagedIndexLocator) ResolveUniqueValues(ctx context.Context, values []any) ([]int64, error) {
	ids, err := locator.page.ResolveUniqueKeys(ctx, locator.indexRoot, locator.indexName, len(values), len(values), func(dst []byte, i int) []byte {
		return AppendCanonicalIndexValue(dst, values[i])
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(ids)
	return slices.Compact(ids), nil
}

// ScanVectorColumn borrows the vector, packed bytes or legacy text for each
// matching row. Callers must consume the data before their callback returns.
func (b *PagedIndexBackend) ScanVectorColumn(ctx context.Context, tenant, name string, column, dims int, filter VectorScanFilter, visit func(int, []float64, []byte, string)) error {
	meta, err := b.indexCatalog(tenant, name)
	if err != nil {
		return err
	}
	if meta == nil {
		return fmt.Errorf("scan vectors: no such table %s/%s", tenant, name)
	}
	return b.page.ScanVectorColumn(ctx, meta.tableRoot, column, dims, filter, visit)
}

// ReadTableRows fetches physical row IDs from a stable table in caller order.
// The resulting rows have the same integer semantics as LoadTable.
func (b *PagedIndexBackend) ReadTableRows(ctx context.Context, tenant, name string, ids []int64) ([][]any, error) {
	meta, err := b.indexCatalog(tenant, name)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return nil, fmt.Errorf("read rows: no such table %s/%s", tenant, name)
	}
	return b.page.ReadTableRows(ctx, meta.tableRoot, name, ids, meta.hasUnique)
}

// LookupIndexRows resolves a complete canonical composite key through the
// on-disk index and returns only matching rows. The caller owns the returned
// slices and can safely project/copy BLOBs without exposing page-cache memory.
func (b *PagedIndexBackend) LookupIndexRows(tenant, table, indexName string, values []any) ([][]any, bool, error) {
	locator, ok, err := b.LocateIndex(tenant, table, indexName)
	if err != nil || !ok {
		return nil, false, err
	}
	key := CanonicalIndexKey(values)
	if locator.sequenceLength > 0 {
		row, found, err := locator.LookupUniqueRow(key)
		if err != nil {
			return nil, false, err
		}
		if !found {
			return [][]any{}, true, nil
		}
		return [][]any{row}, true, nil
	}
	return b.page.LookupIndexRowsByRoot(locator.tableRoot, locator.indexRoot, indexName, key)
}

// PagedIndexLocator is an immutable resolved table/index pair. It is valid for
// the lifetime of its read-only PagedIndexBackend and lets typed serving paths
// bypass repeated catalog and metadata-map work.
type PagedIndexLocator struct {
	page                     *pager.PageBackend
	tableRoot                pager.PageID
	indexRoot                pager.PageID
	indexName                string
	firstKey, sequenceLength int64
}

// LocateIndex resolves one physical index without reading table rows.
func (b *PagedIndexBackend) LocateIndex(tenant, table, indexName string) (*PagedIndexLocator, bool, error) {
	metadata, err := b.indexCatalog(tenant, table)
	if err != nil || metadata == nil {
		return nil, false, err
	}
	// Locators share the lifetime of the catalog entry. Publishing a new
	// table drops the entire metadata entry, including its resolved roots.
	locator, ok := metadata.locators[strings.ToLower(indexName)]
	return locator, ok, nil
}

// IntegerSequence reports the physical order of a complete, immutable
// single-column index. A zero length leaves the B+Tree as the access path.
func (locator *PagedIndexLocator) IntegerSequence() (first, count int64) {
	return locator.firstKey, locator.sequenceLength
}

// LookupUniqueRow decodes the row selected by a complete unique key.
func (locator *PagedIndexLocator) LookupUniqueRow(key []byte) ([]any, bool, error) {
	return locator.LookupProjectedUniqueRow(context.Background(), key, nil)
}

// LookupProjectedUniqueRow returns an owned row with unrequested fields left
// nil. A nil mask selects every column.
func (locator *PagedIndexLocator) LookupProjectedUniqueRow(ctx context.Context, key []byte, columns []bool) ([]any, bool, error) {
	if locator == nil || locator.page == nil {
		return nil, false, errors.New("paged index locator is unavailable")
	}
	if locator.sequenceLength > 0 {
		if ctx != nil && ctx.Err() != nil {
			return nil, false, context.Cause(ctx)
		}
		value, rest, integer := ReadCanonicalIndexInt(key)
		id := value - locator.firstKey
		// Unsigned comparison also rejects keys below the base, even
		// when subtracting the base crosses the signed integer boundary.
		if !integer || len(rest) != 0 || uint64(id) >= uint64(locator.sequenceLength) {
			return nil, false, nil
		}
		return locator.page.LookupProjectedRow(ctx, locator.tableRoot, id, columns)
	}
	return locator.page.LookupProjectedUniqueIndexRowByRoot(ctx, locator.tableRoot, locator.indexRoot, locator.indexName, key, columns)
}

// LookupUniqueColumn performs an exact seek through a unique index and
// invokes visit with one decoded column from the matching table row.
func (locator *PagedIndexLocator) LookupUniqueColumn(key []byte, column int, visit func(any) error) (bool, error) {
	if locator == nil || locator.page == nil {
		return false, errors.New("paged index locator is unavailable")
	}
	if visit == nil {
		return false, errors.New("paged index locator callback is nil")
	}
	return locator.page.LookupUniqueIndexRowColumnByRoot(locator.tableRoot, locator.indexRoot, locator.indexName, key, column, visit)
}

// LookupUniqueTextKey appends the stored text column as a canonical index
// component. The result belongs to the caller, independent of pager pages.
func (locator *PagedIndexLocator) LookupUniqueTextKey(dst, key []byte, column int) ([]byte, bool, error) {
	if locator == nil || locator.page == nil {
		return dst, false, errors.New("paged index locator is unavailable")
	}
	found, err := locator.page.VisitUniqueIndexRowTextByRoot(locator.tableRoot, locator.indexRoot, locator.indexName, key, column, func(text []byte) {
		dst = AppendCanonicalIndexText(dst, text)
	})
	return dst, found, err
}

// LookupUniqueBytesColumn performs an exact unique seek and decodes one BLOB
// column without converting it through any. It is the low-allocation route for
// immutable artifact payloads.
func (locator *PagedIndexLocator) LookupUniqueBytesColumn(key []byte, column int, visit func([]byte) error) (bool, error) {
	if locator == nil || locator.page == nil {
		return false, errors.New("paged index locator is unavailable")
	}
	if visit == nil {
		return false, errors.New("paged index locator callback is nil")
	}
	return locator.page.LookupUniqueIndexRowBytesColumnByRoot(locator.tableRoot, locator.indexRoot, locator.indexName, key, column, visit)
}

type SequentialIndexBytesLookup = pager.SequentialIndexBytesLookup

// NewSequentialBytesLookup prepares repeated BLOB lookups. Close the lookup
// before closing the backend. If borrow is set, the visitor receives a read-only
// view valid until it returns. Otherwise it owns the bytes.
func (locator *PagedIndexLocator) NewSequentialBytesLookup(column int, borrow bool) SequentialIndexBytesLookup {
	return locator.page.NewSequentialUniqueIndexBytesLookup(locator.tableRoot, locator.indexRoot, locator.indexName, column, borrow)
}

// ContainsUnique proves that a unique index key resolves to an existing table
// row without loading that row's value or any overflow BLOB pages.
func (locator *PagedIndexLocator) ContainsUnique(key []byte) (bool, error) {
	if locator == nil || locator.page == nil {
		return false, errors.New("paged index locator is unavailable")
	}
	return locator.page.LookupUniqueIndexRowExistsByRoot(locator.tableRoot, locator.indexRoot, locator.indexName, key)
}

// VerifyUniqueRows checks the key and exact physical locator of each table row
// against the resolved index. Integer columns are decoded as int64.
// keyForRow may reuse its key buffer. Its read-only row view is valid for the
// duration of the callback.
func (locator *PagedIndexLocator) VerifyUniqueRows(keyForRow func([]any) ([]byte, error)) (int64, error) {
	if locator == nil || locator.page == nil {
		return 0, errors.New("paged index locator is unavailable")
	}
	if keyForRow == nil {
		return 0, errors.New("paged index locator callback is nil")
	}
	return locator.page.VerifyUniqueIndexByRoot(locator.tableRoot, locator.indexRoot, locator.indexName, keyForRow)
}

// VerifyUniqueIntegerPrefixPayloads checks locators for rows of integers
// followed by text or a BLOB. Both the reused integers and borrowed payload
// are valid only until the callback returns.
func (locator *PagedIndexLocator) VerifyUniqueIntegerPrefixPayloads(integers []int64, kind ColType, keyForPayload func([]byte) ([]byte, error)) (int64, error) {
	if locator == nil || locator.page == nil {
		return 0, errors.New("paged index locator is unavailable")
	}
	if keyForPayload == nil {
		return 0, errors.New("paged index locator callback is nil")
	}
	if kind != TextType && kind != BlobType {
		return 0, errors.New("paged index payload must be text or a BLOB")
	}
	return locator.page.VerifyUniqueEncodedIndexByRoot(locator.tableRoot, locator.indexRoot, locator.indexName, func(encoded []byte) ([]byte, error) {
		payload, err := pager.DecodeIntegerPrefixPayload(encoded, integers, kind == TextType)
		if err != nil {
			return nil, err
		}
		return keyForPayload(payload)
	})
}

// VerifyUniqueTextBlobRows checks locators for text/BLOB rows. It validates
// the complete BLOB framing before passing borrowed text to the callback.
func (locator *PagedIndexLocator) VerifyUniqueTextBlobRows(keyForText func([]byte) ([]byte, error)) (int64, error) {
	if locator == nil || locator.page == nil {
		return 0, errors.New("paged index locator is unavailable")
	}
	if keyForText == nil {
		return 0, errors.New("paged index locator callback is nil")
	}
	return locator.page.VerifyUniqueEncodedIndexByRoot(locator.tableRoot, locator.indexRoot, locator.indexName, func(encoded []byte) ([]byte, error) {
		text, err := pager.DecodeTextBlobKey(encoded)
		if err != nil {
			return nil, err
		}
		return keyForText(text)
	})
}

// ScanBorrowedRowsSeeking streams an inclusive encoded key interval, reusing
// the row slice across calls to visit. Individual values can be retained.
// Integer columns are returned as int64. The selector may accept a key, stop,
// or return a strictly greater lower bound backed by its own memory.
// The selector's input key is valid for the duration of the callback.
func (locator *PagedIndexLocator) ScanBorrowedRowsSeeking(start, end []byte, selectKey func(key []byte) (seek []byte, stop bool), visit func([]any) bool) error {
	if locator == nil || locator.page == nil {
		return errors.New("paged index locator is unavailable")
	}
	if visit == nil {
		return errors.New("paged index locator callback is nil")
	}
	return locator.page.ScanIndexBorrowedRowsSeekingByRoot(locator.tableRoot, locator.indexRoot, locator.indexName, start, end, selectKey, visit)
}

// ScanIntegerPrefixPayloadsSeeking streams rows made up of the given number
// of integers followed by text or a BLOB. The integer buffer is reused. Text
// bytes are read-only and borrowed until visit returns. BLOBs belong to visit.
func (locator *PagedIndexLocator) ScanIntegerPrefixPayloadsSeeking(start, end []byte, integers []int64, kind ColType, selectKey func([]byte) ([]byte, bool), visit func([]byte) (bool, error)) error {
	if locator == nil || locator.page == nil {
		return errors.New("paged index locator is unavailable")
	}
	if visit == nil {
		return errors.New("paged index locator callback is nil")
	}
	if kind != TextType && kind != BlobType {
		return errors.New("paged index payload must be text or a BLOB")
	}
	text := kind == TextType
	return locator.page.ScanIndexEncodedRowsSeekingByRoot(locator.tableRoot, locator.indexRoot, locator.indexName, start, end, selectKey,
		func(encoded []byte, owned bool) (bool, error) {
			payload, err := pager.DecodeIntegerPrefixPayload(encoded, integers, text)
			if err != nil {
				return false, err
			}
			if !text && !owned {
				payload = bytes.Clone(payload)
			}
			return visit(payload)
		})
}

// ScanIndexRowsRange streams rows in an ordered composite-index interval.
func (b *PagedIndexBackend) ScanIndexRowsRange(tenant, table, indexName string, startValues, endValues []any, fn func([]any) bool) error {
	return b.page.ScanIndexRowsRange(tenant, table, indexName, CanonicalIndexKey(startValues), CanonicalIndexKey(endValues), fn)
}

func storageColumnsToPager(cols []Column) []pager.ColumnInfo {
	out := make([]pager.ColumnInfo, len(cols))
	for i, col := range cols {
		out[i] = pager.ColumnInfo{
			Name:          col.Name,
			NotNull:       col.NotNull,
			StrictJSON:    col.StrictJSON,
			AutoIncrement: col.AutoIncrement,
			Type:          int(col.Type),
			Constraint:    int(col.Constraint),
			PointerTable:  col.PointerTable,
		}
		if col.ForeignKey != nil {
			out[i].FKTable = col.ForeignKey.Table
			out[i].FKColumn = col.ForeignKey.Column
		}
	}
	return out
}

func pagerColumnsToStorage(cols []pager.ColumnInfo) []Column {
	out := make([]Column, len(cols))
	for i, col := range cols {
		out[i] = Column{
			Name:          col.Name,
			NotNull:       col.NotNull,
			StrictJSON:    col.StrictJSON,
			AutoIncrement: col.AutoIncrement,
			Type:          ColType(col.Type),
			Constraint:    ConstraintType(col.Constraint),
			PointerTable:  col.PointerTable,
		}
		if col.FKTable != "" {
			out[i].ForeignKey = &ForeignKeyRef{Table: col.FKTable, Column: col.FKColumn}
		}
	}
	return out
}

func pagerCatalogColumnsToStorage(cols []pager.CatalogColumn) []Column {
	out := make([]Column, len(cols))
	for i, col := range cols {
		out[i] = Column{
			Name:          col.Name,
			NotNull:       col.NotNull,
			StrictJSON:    col.StrictJSON,
			AutoIncrement: col.AutoIncrement,
			Type:          ColType(col.Type),
			Constraint:    ConstraintType(col.Constraint),
			PointerTable:  col.PtrTable,
		}
		if col.FKTable != "" {
			out[i].ForeignKey = &ForeignKeyRef{Table: col.FKTable, Column: col.FKColumn}
		}
	}
	return out
}

func indexEntriesToPager(entries []IndexEntry) []pager.IndexEntry {
	out := make([]pager.IndexEntry, len(entries))
	for i, entry := range entries {
		out[i].Key = append([]byte(nil), entry.Key...)
		out[i].RowIDs = append([]int(nil), entry.RowIDs...)
	}
	return out
}

func (b *PagedIndexBackend) dropMetadata(tenant, name string) {
	b.metadataMu.Lock()
	delete(b.metadata, pagedMetadataKey(tenant, name))
	b.metadataMu.Unlock()
}

func pagedMetadataKey(tenant, name string) tableKey {
	return tableKey{tenant: strings.ToLower(tenant), table: strings.ToLower(name)}
}
