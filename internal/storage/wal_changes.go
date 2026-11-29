// The unit of work the write-ahead log records: which tables a change touched,
// how to compute that from two database states, and how to apply it. Shared by
// the log itself and by the SQL driver's commit path.
package storage

import (
	"fmt"
	"sort"
	"strings"
)

type walRecordType uint8

const (
	walRecordBegin walRecordType = iota + 1
	walRecordApplyTable
	walRecordDropTable
	walRecordCommit
	walRecordAppendRows // delta: only the new rows appended by INSERT
	walRecordUpdateRows // delta: only the rows an UPDATE replaced in place
)

type walRecord struct {
	Seq       uint64
	TxID      uint64
	Tenant    string
	TableName string
	Table     *diskTable
	Type      walRecordType
	WrittenAt int64
	// RowIndexes positions Table.Rows for walRecordUpdateRows: row i of the
	// record replaces row RowIndexes[i] of the table. Unused by other types.
	RowIndexes []int
}

type walOperation struct {
	tenant     string
	name       string
	drop       bool
	appendOnly bool
	// rowIndexes is set for an update-rows delta, positioning table.Rows.
	rowIndexes []int
	table      *diskTable
}

// WALChange describes a persistent change that will be written to the WAL.
type WALChange struct {
	Tenant    string
	Name      string
	Table     *Table
	Drop      bool
	recreated bool
}

// CollectWALChanges computes the delta between two MVCC snapshots.
func CollectWALChanges(prev, next *DB) []WALChange {
	if prev == nil || next == nil {
		return nil
	}
	// A transaction commonly writes just one of many visible tables.
	changes := []WALChange{}
	for tn, nextTenant := range next.tenants {
		var prevTables map[string]*Table
		if prevTenant := prev.tenants[tn]; prevTenant != nil {
			prevTables = prevTenant.tables
		}
		// If there are fewer tables or a new key, some old keys may be gone.
		// Ordinary DML keeps the same directory and needs only one pass.
		mayHaveDrops := len(nextTenant.tables) < len(prevTables)
		for key, nt := range nextTenant.tables {
			pv := prevTables[key]
			if pv == nt {
				continue
			}
			if pv == nil {
				mayHaveDrops = true
			}
			// A table a transaction shadow still shares with the live database
			// has not been written by that transaction.
			if next.isTxShared(nt) {
				continue
			}
			recreated := pv != nil && pv.incarnation != 0 && nt.incarnation != 0 && pv.incarnation != nt.incarnation
			if pv == nil || pv.Version != nt.Version || recreated {
				changes = append(changes, WALChange{Tenant: tn, Name: nt.Name, Table: nt, recreated: recreated})
			}
		}
		if mayHaveDrops {
			for key, pt := range prevTables {
				if nextTenant.tables[key] == nil {
					changes = append(changes, WALChange{Tenant: tn, Name: pt.Name, Drop: true})
				}
			}
		}
	}
	for tn, prevTenant := range prev.tenants {
		if next.tenants[tn] != nil {
			continue
		}
		for _, pt := range prevTenant.tables {
			changes = append(changes, WALChange{Tenant: tn, Name: pt.Name, Drop: true})
		}
	}
	sortWALChanges(changes)
	return changes
}

func sortWALChanges(changes []WALChange) {
	if len(changes) <= 1 {
		return
	}
	sort.SliceStable(changes, func(i, j int) bool {
		if changes[i].Tenant == changes[j].Tenant {
			return strings.ToLower(changes[i].Name) < strings.ToLower(changes[j].Name)
		}
		return strings.ToLower(changes[i].Tenant) < strings.ToLower(changes[j].Tenant)
	})
}

// ApplyWALChanges applies a set of table-level changes to the database. It is
// used by the SQL driver to commit a transaction by merging the transaction's
// delta into the latest shared database instead of replacing the whole DB with
// an older snapshot. The caller must hold LockContentForWrite across conflict
// checking and application, including recycling the replaced table's buffers.
func (db *DB) ApplyWALChanges(changes []WALChange) error {
	for _, ch := range changes {
		if ch.Drop {
			db.mu.Lock()
			td := db.getTenant(ch.Tenant)
			delete(td.tables, strings.ToLower(ch.Name))
			db.mu.Unlock()
			if db.backend != nil {
				onDisk := db.backend.TableExists(ch.Tenant, ch.Name)
				if err := db.dropFromBackend(ch.Tenant, ch.Name, onDisk); err != nil {
					return fmt.Errorf("backend delete %s/%s: %w", ch.Tenant, ch.Name, err)
				}
			}
			db.discardAllStagedInserts(ch.Tenant, ch.Name)
			continue
		}
		if ch.Table == nil {
			continue
		}
		db.mu.Lock()
		tables := db.getTenant(ch.Tenant).tables
		key := strings.ToLower(ch.Name)
		replaced := tables[key]
		tables[key] = ch.Table
		if ch.recreated {
			delete(db.stagedInserts, stagedInsertKey(ch.Tenant, ch.Name))
		}
		db.adoptTwins(replaced, ch.Table)
		db.mu.Unlock()
	}
	return nil
}
