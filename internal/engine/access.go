package engine

import (
	"fmt"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Check before detaching pinned tables or capturing rollback images. Nested
// statements from procedures and triggers also pass through this check.
func checkWriteAccess(db *storage.DB, tenant string, stmt Statement) error {
	if db.IsReadOnly() {
		return fmt.Errorf("database is in read-only mode: %T statements are not allowed: %w", stmt, storage.ErrReadOnlyStorage)
	}
	if !db.HasAccessPolicy() {
		return nil
	}
	var name string
	appendOnly := false
	switch s := stmt.(type) {
	case *Explain:
		if !s.Analyze {
			return nil
		}
		return checkWriteAccess(db, tenant, s.Statement)
	case *Insert:
		name, appendOnly = s.Table, !s.OnConflict.canUpdate()
	case *FlushInserts:
		name, appendOnly = s.Table, true
	case *DiscardInserts:
		return nil // Discard only private staging rows.
	case *CreateTable:
		name, appendOnly = s.Name, true
	case *Update:
		name = s.Table
	case *Delete:
		name = s.Table
	case *DropTable:
		name = s.Name
	case *AlterTable:
		name = s.Table
	case *CreateIndex:
		name = s.Table
	case *DropIndex:
		schema, index := splitObjectName(s.Name)
		if idx, ok := db.Catalog().GetIndexForTenant(tenant, schema, index); ok {
			name = idx.Table
		}
	case *CreateTrigger:
		name = s.Table
		// RegisterTrigger replaces a same-name trigger, even if its old
		// target differs from the new one.
		if !s.IfNotExists {
			if err := checkExistingTriggerAccess(db, tenant, s.Name); err != nil {
				return err
			}
		}
	case *DropTrigger:
		if db.IsAppendOnly() {
			return storage.ErrAppendOnly
		}
		return checkExistingTriggerAccess(db, tenant, s.Name)
	case *Analyze:
		name = s.Table
		if name == "" {
			return db.CheckAllTablesWrite(tenant)
		}
	default:
		// Database-wide append mode also freezes catalog changes and
		// prevents opaque mutating procedures. Read-only calls never enter here.
		if db.IsAppendOnly() {
			return storage.ErrAppendOnly
		}
		return nil
	}
	if err := db.CheckTableWrite(tenant, name, appendOnly); err != nil {
		return fmt.Errorf("table %q: %w", name, err)
	}
	return nil
}

func checkExistingTriggerAccess(db *storage.DB, tenant, name string) error {
	for _, trigger := range db.Catalog().ListTriggers() {
		if trigger.Name == name {
			return db.CheckTableWrite(tenant, trigger.Table, false)
		}
	}
	return nil
}
