// Finding, adding and removing tables within a tenant, including the
// did-you-mean suggestion an unknown table name produces and the lazy load a
// disk-backed mode performs on a cache miss.
package storage

import (
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"sync/atomic"
)

// ErrTableNotFound identifies an absent table without masking backend errors.
var ErrTableNotFound = errors.New("no such table")

// getTenant returns a writable table directory for the tenant, creating it
// if necessary. The caller holds db.mu for writing or owns the database
// exclusively during construction.
func (db *DB) getTenant(tn string) *tenantDB {
	tn = strings.ToLower(tn)
	td := db.tenants[tn]
	if td == nil {
		td = &tenantDB{tables: map[string]*Table{}}
		db.tenants[tn] = td
	}
	td.detachTableDirectory()
	return td
}

// borrowTableDirectory installs or joins the loan counter for this map.
// Called with db.mu held for reading. Every borrower releases its loan.
func (td *tenantDB) borrowTableDirectory() *atomic.Int64 {
	loans := td.tableLoans.Load()
	if loans == nil {
		loans = new(atomic.Int64)
		if !td.tableLoans.CompareAndSwap(nil, loans) {
			loans = td.tableLoans.Load()
		}
	}
	loans.Add(1)
	return loans
}

func (td *tenantDB) detachTableDirectory() {
	loans := td.tableLoans.Load()
	if td.tablesBorrowed || (loans != nil && loans.Load() != 0) {
		td.tables = maps.Clone(td.tables)
		td.tableLoans.Store(nil)
		td.tablesBorrowed = false
	}
}

// getTenantRO returns the tenantDB for reading. Returns nil if it does not
// exist (no allocation). Caller must hold db.mu.RLock().
func (db *DB) getTenantRO(tn string) *tenantDB {
	return db.tenants[strings.ToLower(tn)]
}

// ResidentTable checks the current table identity without I/O or LRU updates.
// A caller using the table contents must already hold the content lock.
func ResidentTable(db *DB, tenant, name string) *Table {
	tn, key := strings.ToLower(tenant), strings.ToLower(name)
	db.mu.RLock()
	var table *Table
	if td := db.tenants[tn]; td != nil {
		table = td.tables[key]
	}
	backend := db.backend
	db.mu.RUnlock()
	if table != nil {
		return table
	}
	switch b := backend.(type) {
	case *HybridBackend:
		return b.pool.peek(tn, key)
	case *PagedIndexBackend:
		return b.pool.peek(tn, key)
	default:
		return nil
	}
}

// Get returns a table by name for the given tenant.
// When a StorageBackend is attached, tables not found in memory are loaded
// from the backend on demand (lazy loading).
func (db *DB) Get(tn, name string) (*Table, error) {
	t, found := func() (*Table, bool) {
		db.mu.RLock()
		defer db.mu.RUnlock()
		td := db.getTenantRO(tn)
		if td == nil {
			return nil, false
		}
		t, ok := td.tables[strings.ToLower(name)]
		return t, ok
	}()
	if found {
		return t, nil
	}

	// Not in memory – try the backend.
	if db.backend != nil {
		t, err := db.backend.LoadTable(tn, name)
		if err != nil {
			return nil, fmt.Errorf("backend load %s/%s: %w", tn, name, err)
		}
		if t != nil {
			// ModeIndex, ModeHybrid, and ModePagedIndex own loaded tables
			// through their own bounded pool rather than DB.tenants.
			// Retaining another pointer in DB.tenants would turn a cache
			// eviction into a no-op and make memory grow with every table
			// ever queried. This does not put mutations at risk: the
			// returned *Table is the very same pointer the backend's pool
			// holds, so an in-place INSERT/UPDATE/DELETE stays visible to
			// that pool. DB.Sync and DB.Close additionally consult the
			// backend's PooledTables (when it implements pooledTableSource)
			// to find and flush exactly these leases, and the pool itself
			// flushes a dirty table before dropping it under memory
			// pressure (see BufferPool.evictionSaver). So the caller's
			// reference is a query-scoped lease for memory-retention
			// purposes only — it remains valid while that statement holds
			// DB.contentMu and becomes collectible once both caller and
			// pool release it — never for durability.
			if !db.backendTablesEvictable() {
				db.mu.Lock()
				db.getTenant(tn).tables[strings.ToLower(t.Name)] = t
				db.mu.Unlock()
			}
			return t, nil
		}
	}

	return nil, db.noSuchTableError(tn, name)
}

// noSuchTableError builds the "no such table" error for Get, adding a
// "did you mean ...?" hint when an existing table name is a close typo
// match. This is a plain edit-distance heuristic (see suggestSimilar), not
// an AI feature — it only fires on the already-slow not-found path.
func (db *DB) noSuchTableError(tn, name string) error {
	if suggestion := suggestSimilar(name, db.candidateTableNames(tn)); suggestion != "" {
		return fmt.Errorf("%w %q (tenant %q) - did you mean %q?", ErrTableNotFound, name, tn, suggestion)
	}
	return fmt.Errorf("%w %q (tenant %q)", ErrTableNotFound, name, tn)
}

// candidateTableNames lists table names known for the tenant, both resident
// in memory and (if a backend is attached) on disk, for typo suggestions.
func (db *DB) candidateTableNames(tn string) []string {
	db.mu.RLock()
	td := db.getTenantRO(tn)
	var names []string
	if td != nil {
		names = make([]string, 0, len(td.tables))
		for _, t := range td.tables {
			names = append(names, t.Name)
		}
	}
	db.mu.RUnlock()
	if db.backend != nil {
		if diskNames, err := db.backend.ListTableNames(tn); err == nil {
			names = append(names, diskNames...)
		}
	}
	return names
}

// backendTablesEvictable reports modes whose backend, rather than DB.tenants,
// is the owner of lazily loaded tables. Keeping this policy explicit is
// important: schemas and manifest metadata stay resident, row payloads do
// not. Mutable tables created in the current process remain in the catalog
// until they are explicitly Evict'ed or the DB is reopened.
func (db *DB) backendTablesEvictable() bool {
	return db.backend != nil && (db.storageMode == ModeIndex || db.storageMode == ModeHybrid || db.storageMode == ModePagedIndex)
}

// Put adds a new table to the tenant; returns error if it already exists.
// When a StorageBackend is attached, the table is also checked against the
// backend to prevent duplicates, and optionally persisted immediately when
// SyncOnMutate is configured.
func (db *DB) Put(tn string, t *Table) error {
	if err := db.CheckTableWrite(tn, t.Name, true); err != nil {
		return err
	}
	exists := func() bool {
		db.mu.Lock()
		defer db.mu.Unlock()
		td := db.getTenant(tn)
		lc := strings.ToLower(t.Name)
		if _, exists := td.tables[lc]; exists {
			return true
		}
		// Also check the backend for tables that may be on disk but not loaded.
		if db.backend != nil && db.backend.TableExists(tn, t.Name) {
			return true
		}
		td.tables[lc] = t
		return false
	}()
	if exists {
		return fmt.Errorf("table %q already exists (tenant %q)", t.Name, tn)
	}

	// An uncommitted CREATE belongs to the shadow. Saving it through the
	// shared backend would leak it after rollback and conflict with COMMIT.
	if db.backend != nil && !db.IsShadow() {
		if err := db.backend.SaveTable(tn, t); err != nil {
			return fmt.Errorf("backend save %s/%s: %w", tn, t.Name, err)
		}
	}
	return nil
}

// Replace overwrites tenant/name with t in one step, unlike a Drop followed
// by a Put: those are two separate lock acquisitions, so a concurrent reader
// calling Get in between them observes the table as briefly not existing at
// all, even though conceptually it never stopped having data (see
// refreshMaterializedView, the caller this exists for -- a materialized
// view's cache table is rebuilt by dropping the old one and putting the
// new one back under the same name). Replace instead reassigns the table
// map's entry directly under a single db.mu.Lock, so there is no window
// where tenant/name is absent. Unlike Put it never rejects an existing
// table -- that check exists for CREATE TABLE's "already exists" error,
// which does not apply to a caller that is deliberately replacing content.
func (db *DB) Replace(tn string, t *Table) error {
	if err := db.CheckTableWrite(tn, t.Name, false); err != nil {
		return err
	}
	func() {
		db.mu.Lock()
		defer db.mu.Unlock()
		td := db.getTenant(tn)
		td.tables[strings.ToLower(t.Name)] = t
	}()
	if db.backend != nil {
		// SaveTable overwrites an existing on-disk table (every backend's
		// periodic full-sync path already calls it against tables it saved
		// before), so this needs no preceding DeleteTable -- which would
		// reopen the same absent-in-between window on the backend's file(s)
		// that this method exists to close for the in-memory map.
		if err := db.backend.SaveTable(tn, t); err != nil {
			return fmt.Errorf("backend save %s/%s: %w", tn, t.Name, err)
		}
	}
	db.discardAllStagedInserts(tn, t.Name)
	return nil
}

// DiscardCachedTable drops tenant/name from the DB's in-memory table cache
// without persisting it first, then reports whether it was present.
//
// Put always caches the table it creates in db.tenants, even for the
// evictable backends (ModeIndex/ModeHybrid/ModePagedIndex) that otherwise
// keep loaded tables out of db.tenants precisely so they can be evicted (see
// Get). A caller that then writes directly to the backend -- bypassing that
// cached pointer entirely, as AppendRowsFast does -- leaves it stale: it
// still reads back whatever Put originally wrote (typically an empty table),
// not what is now on disk. DiscardCachedTable clears that stale pointer so
// the next Get falls through to the backend and sees current data.
//
// This is only safe when the backend is already known to be authoritative
// for tenant/name. Calling it on a table whose in-memory copy has mutations
// the backend does not yet have loses those mutations.
func (db *DB) DiscardCachedTable(tenant, name string) bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	td := db.getTenant(tenant)
	lc := strings.ToLower(name)
	if _, ok := td.tables[lc]; !ok {
		return false
	}
	delete(td.tables, lc)
	return true
}

// Drop removes a table from the tenant (and from the backend if attached).
func (db *DB) Drop(tn, name string) error {
	if err := db.CheckTableWrite(tn, name, false); err != nil {
		return err
	}
	onDisk, found := func() (bool, bool) {
		db.mu.Lock()
		defer db.mu.Unlock()
		td := db.getTenant(tn)
		lc := strings.ToLower(name)
		_, inMemory := td.tables[lc]
		onDisk := db.backend != nil && db.backend.TableExists(tn, name)
		if !inMemory && !onDisk {
			return false, false
		}
		delete(td.tables, lc)
		return onDisk, true
	}()
	if !found {
		return db.noSuchTableError(tn, name)
	}

	if err := db.dropFromBackend(tn, name, onDisk); err != nil {
		return fmt.Errorf("backend delete %s/%s: %w", tn, name, err)
	}
	db.discardAllStagedInserts(tn, name)
	return nil
}

// ListTables returns the tables in a tenant sorted by name.
// When a StorageBackend is attached, tables that exist on disk but are not
// currently loaded into memory are loaded on demand.
func (db *DB) ListTables(tn string) []*Table {
	// In the evictable modes the tenant catalog deliberately does not own
	// backend-loaded row data. ListTables is an explicit all-table operation,
	// so return transient table leases rather than repopulating that catalog.
	if db.backendTablesEvictable() {
		names, err := db.backend.ListTableNames(tn)
		if err != nil {
			return nil
		}
		out := make([]*Table, 0, len(names))
		for _, name := range names {
			if t, err := db.Get(tn, name); err == nil && t != nil {
				out = append(out, t)
			}
		}
		return out
	}

	// If a backend is attached, ensure we know about all tables on disk.
	if db.backend != nil {
		if diskNames, err := db.backend.ListTableNames(tn); err == nil {
			for _, n := range diskNames {
				lc := strings.ToLower(n)
				db.mu.RLock()
				td := db.getTenantRO(tn)
				inMem := td != nil && td.tables[lc] != nil
				db.mu.RUnlock()
				if !inMem {
					// Load from backend
					if t, err := db.backend.LoadTable(tn, n); err == nil && t != nil {
						if !db.backendTablesEvictable() {
							db.mu.Lock()
							db.getTenant(tn).tables[lc] = t
							db.mu.Unlock()
						}
					}
				}
			}
		}
	}

	db.mu.RLock()
	td := db.getTenantRO(tn)
	if td == nil || len(td.tables) == 0 {
		db.mu.RUnlock()
		return nil
	}
	names := make([]string, 0, len(td.tables))
	for k := range td.tables {
		names = append(names, k)
	}
	sort.Strings(names)
	out := make([]*Table, len(names))
	for i, n := range names {
		out[i] = td.tables[n]
	}
	db.mu.RUnlock()
	return out
}

// TenantHasForeignKeys reports whether any table in the tenant declares a
// foreign key. The caller must hold the content lock while inspecting schemas.
func (db *DB) TenantHasForeignKeys(tenant string) bool {
	db.mu.RLock()
	_, memory := db.backend.(*MemoryBackend)
	if db.backend == nil || memory {
		// These backends keep every table in the tenant directory. An
		// existence check can stop at the first match and needs no sort.
		defer db.mu.RUnlock()
		if td := db.getTenantRO(tenant); td != nil {
			for _, table := range td.tables {
				if tableHasForeignKeys(table) {
					return true
				}
			}
		}
		return false
	}
	db.mu.RUnlock()

	// A persistent backend may have nonresident tables with foreign keys.
	for _, table := range db.ListTables(tenant) {
		if tableHasForeignKeys(table) {
			return true
		}
	}
	return false
}

func tableHasForeignKeys(table *Table) bool {
	for i := range table.Cols {
		col := &table.Cols[i]
		if col.Constraint == ForeignKey && col.ForeignKey != nil {
			return true
		}
	}
	return false
}

// tableForgetter is implemented by backends that need to hear about the DROP of
// a table they never persisted, so a snapshot write of that table that is in
// flight (DB.Sync) does not install it afterwards. See DiskBackend.forgetTable.
type tableForgetter interface {
	forgetTable(tenant, name string)
}

// dropFromBackend removes a dropped table from the backend. onDisk is whether
// the backend knew the table when the caller removed it from the catalog.
func (db *DB) dropFromBackend(tn, name string, onDisk bool) error {
	if db.backend == nil {
		return nil
	}
	if onDisk {
		return db.backend.DeleteTable(tn, name)
	}
	f, ok := db.backend.(tableForgetter)
	if !ok {
		return nil
	}
	f.forgetTable(tn, name)
	// A snapshot write may have installed the table between the caller's
	// existence check and the forget above; it cannot install after it.
	if db.backend.TableExists(tn, name) {
		return db.backend.DeleteTable(tn, name)
	}
	return nil
}
