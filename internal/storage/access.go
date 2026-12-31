package storage

import (
	"errors"
	"fmt"
	"maps"
	"strings"
)

// AccessMode limits mutations for the lifetime of an open handle.
type AccessMode uint8

const (
	AccessReadWrite AccessMode = iota
	AccessAppendOnly
	AccessReadOnly
)

var ErrAppendOnly = errors.New("storage is append-only")

// Policies are immutable after publication. A transaction shares the policy
// it began with, and checks its identity again under the commit lock.
type accessPolicy struct {
	appendOnly bool
	tables     map[TableRef]AccessMode
}

func accessKey(tenant, table string) TableRef {
	return TableRef{Tenant: strings.ToLower(tenant), Table: strings.ToLower(table)}
}

func newAccessPolicy(cfg StorageConfig) (*accessPolicy, error) {
	if cfg.ReadOnly && cfg.AppendOnly {
		return nil, errors.New("read-only and append-only cannot be combined")
	}
	if !cfg.AppendOnly && len(cfg.TableAccess) == 0 {
		return nil, nil
	}
	p := &accessPolicy{appendOnly: cfg.AppendOnly}
	if len(cfg.TableAccess) > 0 {
		p.tables = make(map[TableRef]AccessMode, len(cfg.TableAccess))
		for ref, mode := range cfg.TableAccess {
			if ref.Tenant == "" || ref.Table == "" || mode > AccessReadOnly {
				return nil, fmt.Errorf("invalid access mode or table reference for %q/%q", ref.Tenant, ref.Table)
			}
			key := accessKey(ref.Tenant, ref.Table)
			if _, ok := p.tables[key]; ok {
				return nil, fmt.Errorf("duplicate table access rule for %q/%q", ref.Tenant, ref.Table)
			}
			p.tables[key] = mode
		}
	}
	return p, nil
}

// IsAppendOnly reports the database-wide append restriction.
func (db *DB) IsAppendOnly() bool {
	p := db.access.Load()
	return p != nil && p.appendOnly
}

// HasAccessPolicy reports whether additional write checks are required.
func (db *DB) HasAccessPolicy() bool { return db.access.Load() != nil }

// SameAccessPolicy detects a restriction installed after a transaction began.
func (db *DB) SameAccessPolicy(other *DB) bool { return db.access.Load() == other.access.Load() }

// TableAccess reports the stricter of the database and named table modes.
func (db *DB) TableAccess(tenant, table string) AccessMode {
	if db.IsReadOnly() {
		return AccessReadOnly
	}
	p := db.access.Load()
	if p == nil {
		return AccessReadWrite
	}
	mode := AccessReadWrite
	if len(p.tables) > 0 {
		mode = p.tables[accessKey(tenant, table)]
	}
	if p.appendOnly && mode == AccessReadWrite {
		return AccessAppendOnly
	}
	return mode
}

// CheckTableWrite checks a plain append or a destructive change.
func (db *DB) CheckTableWrite(tenant, table string, appendOnly bool) error {
	switch db.TableAccess(tenant, table) {
	case AccessReadOnly:
		return ErrReadOnlyStorage
	case AccessAppendOnly:
		if !appendOnly {
			return ErrAppendOnly
		}
	}
	return nil
}

// CheckAllTablesWrite checks a tenant-wide change without fetching any rows.
// A rule for a future table must not block work on the existing tables.
func (db *DB) CheckAllTablesWrite(tenant string) error {
	if db.IsReadOnly() {
		return ErrReadOnlyStorage
	}
	p := db.access.Load()
	if p == nil {
		return nil
	}
	if p.appendOnly {
		return ErrAppendOnly
	}
	tenant = strings.ToLower(tenant)
	for ref, mode := range p.tables {
		if ref.Tenant == tenant && mode != AccessReadWrite && db.TableExists(tenant, ref.Table) {
			return fmt.Errorf("table %q: %w", ref.Table, db.CheckTableWrite(tenant, ref.Table, false))
		}
	}
	return nil
}

// RestrictTables tightens access to named tables on this handle. Call it
// between statements, for example after loading a static reference table.
// Names are matched case-insensitively and need not be resident.
func (db *DB) RestrictTables(tenant string, mode AccessMode, tables ...string) error {
	if tenant == "" || len(tables) == 0 || (mode != AccessAppendOnly && mode != AccessReadOnly) {
		return errors.New("expected tenant, restrictive access mode and table names")
	}
	db.contentMu.Lock()
	defer db.contentMu.Unlock()
	if err := db.CheckOpenForWrite(); err != nil {
		return err
	}
	if db.IsShadow() {
		return errors.New("cannot change access on a transaction shadow")
	}
	p := &accessPolicy{}
	if old := db.access.Load(); old != nil {
		p.appendOnly = old.appendOnly
		p.tables = maps.Clone(old.tables)
	}
	if p.tables == nil {
		p.tables = make(map[TableRef]AccessMode)
	}
	changed := false
	for _, name := range tables {
		if name == "" {
			return errors.New("empty table name")
		}
		key := accessKey(tenant, name)
		if mode < p.tables[key] {
			return fmt.Errorf("cannot relax access for table %q", name)
		}
		if mode != p.tables[key] {
			p.tables[key] = mode
			changed = true
		}
	}
	if changed {
		db.access.Store(p)
	}
	return nil
}

// EnableAppendOnly prevents destructive SQL writes for the rest of this
// handle's lifetime. Call it between statements after initial setup.
func (db *DB) EnableAppendOnly() {
	db.contentMu.Lock()
	defer db.contentMu.Unlock()
	old := db.access.Load()
	p := &accessPolicy{appendOnly: true}
	if old != nil {
		if old.appendOnly {
			return
		}
		p.tables = old.tables
	}
	db.access.Store(p)
}

// Only a permanent table rule allows rollback snapshots to borrow rows.
// The database-level SetReadOnly toggle can change between calls.
func (db *DB) tableSealed(tenant, table string) bool {
	p := db.access.Load()
	return p != nil && p.tables[accessKey(tenant, table)] == AccessReadOnly
}
