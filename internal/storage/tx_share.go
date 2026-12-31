package storage

import (
	"maps"
	"sync"
	"sync/atomic"
)

// Lazily shared transaction snapshots.
//
// A SQL transaction runs against a private shadow of the database. Building
// that shadow by copying every table made BEGIN cost O(rows in the whole
// database): a transaction that read one row of a 100000-row table paid for
// copying the row headers and the constraint-value index of that table (and of
// every other table) before it could run, and then threw the copy away.
//
// SnapshotForTxShared builds the shadow without copying anything. It maps every
// table of the shadow to the *live* *Table instance and pins that instance in
// the live database, using the copy-on-write protocol direct result streams
// already rely on (see PinTableForStream and DetachPinnedTableForWrite):
//
//   - A live writer that is about to modify a pinned table first swaps in a
//     private copy for itself, leaving the pinned instance byte-for-byte what it
//     was at BEGIN. The transaction therefore keeps reading its BEGIN-time
//     snapshot no matter what other connections commit afterwards.
//   - The shadow, on its own first write to a shared table, replaces its entry
//     with a private copy (cloneTableForTx, the same copy BEGIN used to make
//     eagerly) and drops the pin. A table the transaction never writes is never
//     copied.
//
// A table that is still shared when the transaction commits is by construction
// unchanged, so TxBase.Changes skips it; the tables the transaction did write
// are private copies that ApplyWALChanges installs into the live database.
//
// Backends whose tables are owned by an evictable pool cannot be pinned, so
// those databases keep using the eager SnapshotForTx / SnapshotForReadTx.

// txTablePins registers the immutable BEGIN directory once on the source.
// Membership is checked on writes, so a read-only transaction needs no
// per-table pin bookkeeping. The maps remain immutable until release.
type txTablePins struct {
	source     *DB
	prev, next *txTablePins // protected by source.streamSnapshotMu
	one        *Table
	tables     map[string]map[string]*Table
	loans      []*atomic.Int64

	mu            sync.Mutex // protects the detach counters, read by both DBs
	firstDetached *Table
	firstCount    int
	moreDetached  map[*Table]int
}

// lookup optionally consumes a pin. The same Table may be registered in
// several tenants, so each registration keeps its own pin.
func (p *txTablePins) lookup(t *Table, take bool) bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.one != nil {
		if p.one != t || p.firstDetached != nil {
			return false
		}
		if take {
			p.firstDetached = t
		}
		return true
	}
	key := canonicalTableName(t.Name)
	skip := p.moreDetached[t]
	if p.firstDetached == t {
		skip = p.firstCount
	}
	for _, tables := range p.tables {
		if tables[key] != t {
			continue
		}
		if skip > 0 {
			skip--
			continue
		}
		if take {
			p.consumeLocked(t)
		}
		return true
	}
	return false
}

func (p *txTablePins) consumeLocked(t *Table) {
	if p.firstDetached == nil || p.firstDetached == t {
		p.firstDetached = t
		p.firstCount++
		return
	}
	if p.moreDetached == nil {
		p.moreDetached = make(map[*Table]int)
	}
	p.moreDetached[t]++
}

// canShareTablesWithTx reports whether tx shadows of db may share its tables.
func (db *DB) canShareTablesWithTx() bool {
	return db != nil && !db.backendTablesEvictable()
}

// SnapshotForTxShared is SnapshotForTx without the up-front table copy. The
// returned release function unpins the tables the shadow still shares; the
// caller must run it exactly when the transaction ends (commit or rollback),
// and may run it more than once. As for SnapshotForTx, the caller must hold
// LockContentForRead while taking the snapshot.
func (db *DB) SnapshotForTxShared() (base *TxBase, shadow *DB, release func()) {
	shadow = newShadowDB()
	db.copyRuntimeState(shadow, true)
	markShadow(shadow)

	if db.canShareTablesWithTx() {
		base = &TxBase{stableIdentity: true}
		return base, shadow, db.shareTablesInto(shadow, base)
	}
	// Evictable backends still need private table copies from the outset.
	db.mu.RLock()
	base = &TxBase{tableCount: db.residentTableCountLocked()}
	if base.tableCount > 1 {
		base.versions = make(map[TableRef]txTableVersion, base.tableCount)
	}
	for tn, tdb := range db.tenants {
		shadow.tenants[tn] = &tenantDB{tables: maps.Clone(tdb.tables)}
		for key, table := range tdb.tables {
			base.recordVersion(tn, key, table)
		}
	}
	db.mu.RUnlock()
	for _, tenant := range shadow.tenants {
		for key, table := range tenant.tables {
			tenant.tables[key] = cloneTableForTx(table)
		}
	}
	return base, shadow, func() {}
}

func (db *DB) residentTableCountLocked() int {
	count := 0
	for _, tdb := range db.tenants {
		count += len(tdb.tables)
	}
	return count
}

// SnapshotForReadTxShared is SnapshotForReadTx without the up-front table copy.
// See SnapshotForTxShared for the release contract.
func (db *DB) SnapshotForReadTxShared() (shadow *DB, release func()) {
	if !db.canShareTablesWithTx() {
		return db.SnapshotForReadTx(), func() {}
	}
	shadow = newShadowDB()
	db.copyRuntimeState(shadow, true)
	markShadow(shadow)
	return shadow, db.shareTablesInto(shadow, nil)
}

// shareTablesInto maps every table of db into shadow (and, when base is not
// nil, records its identity and Version in base), pinning each table in db. It
// returns the idempotent function that undoes the pins still held.
func (db *DB) shareTablesInto(shadow *DB, base *TxBase) (release func()) {
	db.mu.RLock()
	count := db.residentTableCountLocked()
	pins := &txTablePins{source: db}
	if count > 1 {
		pins.tables = make(map[string]map[string]*Table, len(db.tenants))
		pins.loans = make([]*atomic.Int64, 0, len(db.tenants))
	}
	if base != nil {
		base.tableCount = count
		if count > 1 {
			base.tables = pins.tables
			shadow.txBase = base
		}
	}
	for tenant, td := range db.tenants {
		if count <= 1 {
			shadow.tenants[tenant] = &tenantDB{tables: maps.Clone(td.tables)}
			for key, table := range td.tables {
				pins.one = table
				if base != nil {
					base.recordVersion(tenant, key, table)
				}
			}
			continue
		}
		loans := td.borrowTableDirectory()
		pins.loans = append(pins.loans, loans)
		borrower := &tenantDB{tables: td.tables, tablesBorrowed: true}
		borrower.tableLoans.Store(loans)
		shadow.tenants[tenant] = borrower
		pins.tables[tenant] = td.tables
	}
	if count != 0 {
		shadow.txShared = pins
		db.streamSnapshotMu.Lock()
		pins.next = db.txPinGroups
		if pins.next != nil {
			pins.next.prev = pins
		}
		db.txPinGroups = pins
		db.streamSnapshotMu.Unlock()
	}
	db.mu.RUnlock()

	var once sync.Once
	return func() { once.Do(func() { shadow.releaseSharedTables(pins, count != 0) }) }
}

// releaseSharedTables removes the snapshot's whole pin group.
func (db *DB) releaseSharedTables(pins *txTablePins, registered bool) {
	db.streamSnapshotMu.Lock()
	db.txShared = nil
	private := db.txPrivate
	db.txPrivate = nil
	db.streamSnapshotMu.Unlock()
	// Copies the transaction made but did not commit hand their unused twins
	// back; a committed copy has no origin left and is skipped.
	for _, t := range private {
		db.returnTwins(t)
	}
	if registered {
		source := pins.source
		source.streamSnapshotMu.Lock()
		if pins.prev == nil {
			source.txPinGroups = pins.next
		} else {
			pins.prev.next = pins.next
		}
		if pins.next != nil {
			pins.next.prev = pins.prev
		}
		pins.prev, pins.next = nil, nil
		source.streamSnapshotMu.Unlock()
	}
	for _, loans := range pins.loans {
		loans.Add(-1)
	}
}

// pinnedOnSourceLocked checks a DB's outgoing stream and transaction pins.
func (db *DB) pinnedOnSourceLocked(t *Table) bool {
	if db.streamSnapshots[t] != 0 {
		return true
	}
	for pins := db.txPinGroups; pins != nil; pins = pins.next {
		if pins.lookup(t, false) {
			return true
		}
	}
	return false
}

// pinnedLocked reports whether t must not be written in place: a stream reads
// it, or it is a table this transaction shadow still shares with the database
// it was taken from. The caller holds streamSnapshotMu.
func (db *DB) pinnedLocked(t *Table) bool {
	return db.pinnedOnSourceLocked(t) || db.txShared.lookup(t, false)
}

// isTxShared reports whether t is still shared with the database this
// transaction shadow was taken from, which means the transaction has not
// written it.
func (db *DB) isTxShared(t *Table) bool {
	if db == nil {
		return false
	}
	db.streamSnapshotMu.Lock()
	shared := db.txShared.lookup(t, false)
	db.streamSnapshotMu.Unlock()
	return shared
}

// shareHolding reports which group keeps a table shared with the source.
func (db *DB) shareHolding(t *Table) *txTablePins {
	db.streamSnapshotMu.Lock()
	defer db.streamSnapshotMu.Unlock()
	if db.txShared.lookup(t, false) {
		return db.txShared
	}
	return nil
}

// privateCopyOfShared returns the table a transaction shadow writes to in place
// of the shared table t. schemaWrite selects the deep copy ALTER TABLE needs;
// every other writer replaces whole row slices and can share scalar rows.
//
// The source's content read lock is held while copying: the source database
// owns t and may update bookkeeping on it that a copy would otherwise read
// concurrently.
func privateCopyOfShared(src *DB, t *Table, schemaWrite bool) *Table {
	src.LockContentForRead()
	defer src.UnlockContentForRead()
	if schemaWrite {
		return cloneTable(t)
	}
	return cloneTableForSharedTx(t)
}

// DetachAllPinnedForWrite makes every pinned table of db private to a writer,
// for statements whose effect on existing tables is not known to be confined to
// one named table. It is the conservative companion to DetachPinnedTableForWrite
// and must be called under the same conditions.
func (db *DB) DetachAllPinnedForWrite() {
	if db == nil || db.backendTablesEvictable() {
		return
	}
	type ref struct{ tenant, name string }
	var pinned []ref
	db.mu.RLock()
	db.streamSnapshotMu.Lock()
	if len(db.streamSnapshots) > 0 || db.txPinGroups != nil || db.txShared != nil {
		for tn, tdb := range db.tenants {
			for _, t := range tdb.tables {
				if db.pinnedLocked(t) && !db.tableSealed(tn, t.Name) {
					pinned = append(pinned, ref{tn, t.Name})
				}
			}
		}
	}
	db.streamSnapshotMu.Unlock()
	db.mu.RUnlock()
	for _, r := range pinned {
		db.DetachPinnedTableForSchemaWrite(r.tenant, r.name)
	}
}
