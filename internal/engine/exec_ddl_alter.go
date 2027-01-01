// ALTER TABLE.
package engine

import (
	"fmt"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func executeAlterTable(env ExecEnv, s *AlterTable) (*ResultSet, error) {
	t, err := env.db.Get(env.tenant, s.Table)
	if err != nil {
		return nil, err
	}

	if s.AddColumn != nil {
		if _, err := t.ColIndex(s.AddColumn.Name); err == nil {
			return nil, fmt.Errorf("duplicate column name: column %q already exists on table %q", s.AddColumn.Name, t.Name)
		}
		var fill any
		if len(t.Rows) > 0 {
			if s.AddColumn.HasDefault {
				fill, err = coerceColumnDefault(env, *s.AddColumn)
				if err != nil {
					return nil, err
				}
			}
			if fill == nil && s.AddColumn.NotNull {
				return nil, fmt.Errorf("cannot add NOT NULL column %q without a non-null default", s.AddColumn.Name)
			}
			if fill != nil && (s.AddColumn.Constraint == storage.Unique || s.AddColumn.Constraint == storage.PrimaryKey) && len(t.Rows) > 1 {
				return nil, fmt.Errorf("default violates uniqueness of %q", s.AddColumn.Name)
			}
			if fill != nil && s.AddColumn.ForeignKey != nil {
				return nil, fmt.Errorf("cannot backfill a foreign key with a non-null default")
			}
		}
		if s.AddColumn.Constraint == storage.PrimaryKey && len(compositePrimaryKey(t)) != 0 {
			return nil, fmt.Errorf("multiple PRIMARY KEY declarations")
		}
		if len(s.AddChecks) > 0 {
			nextCols := append(append([]storage.Column(nil), t.Cols...), *s.AddColumn)
			if err := validateCheckConstraintSchema(t.Name, nextCols, s.AddChecks); err != nil {
				return nil, err
			}
			tmpTable := storage.NewTable(t.Name, nextCols, t.IsTemp)
			tmpTable.CheckConstraints = s.AddChecks
			rowBuf := make([]any, len(nextCols))
			for _, row := range t.Rows {
				copy(rowBuf, row)
				rowBuf[len(nextCols)-1] = fill
				if err := validateCheckConstraints(env, tmpTable, rowBuf); err != nil {
					return nil, err
				}
			}
		}
		// Added through storage rather than by appending to t.Cols here:
		// storage.Table owns the column-name index that ColIndex answers
		// from, and appending to Cols alone leaves a column no lookup can
		// resolve. Table.AddColumn also rejects a duplicate name before it
		// mutates anything, and backfills existing rows. See its doc comment.
		if err := t.AddColumn(*s.AddColumn); err != nil {
			return nil, err
		}
		if fill != nil {
			for _, row := range t.Rows {
				row[len(row)-1] = storage.CloneRowCell(fill)
			}
		}
		if len(s.AddChecks) > 0 {
			t.CheckConstraints = append(t.CheckConstraints, s.AddChecks...)
		}
		t.InvalidateStats()
		// Deliberately no db.Put: t is the live table and has just been
		// mutated in place. Put treats an existing table as a conflict, so
		// calling it here made ALTER TABLE ADD COLUMN fail unconditionally,
		// after having already widened the schema and every row.
		//
		// Durability comes from where every other in-place schema change gets
		// it — executeCreateIndex does exactly this. The version bump is what
		// makes the statement visible to the write-ahead log's change diff,
		// and the full-table sentinel makes the record it writes carry the new
		// column list rather than a row delta.
		t.Version++
		t.MarkDirtyFrom(-1)
	}
	if s.RenameColumnFrom != "" {
		// Renaming a referenced column also rewrites child schemas.
		// Check before changing either side of the foreign key.
		children := env.db.ListTables(env.tenant)
		for _, child := range children {
			if err := env.db.CheckTableWrite(env.tenant, child.Name, false); err != nil {
				for _, col := range child.Cols {
					ref := col.ForeignKey
					if ref != nil && strings.EqualFold(ref.Table, s.Table) && strings.EqualFold(ref.Column, s.RenameColumnFrom) {
						return nil, fmt.Errorf("foreign key on %q: %w", child.Name, err)
					}
				}
			}
		}
		if err := t.RenameColumn(s.RenameColumnFrom, s.RenameColumnTo); err != nil {
			return nil, err
		}
		// Index definitions exist both on the table (for execution) and in the
		// catalog (for sys.indexes/PRAGMA introspection and persistence).
		env.db.Catalog().RenameIndexColumnForTenant(env.tenant, s.Table, s.RenameColumnFrom, s.RenameColumnTo)
		invalidateConstraintIndexes(t)
		for _, child := range children {
			if env.db.TableAccess(env.tenant, child.Name) != storage.AccessReadWrite {
				continue
			}
			if env.db.DetachPinnedTableForSchemaWrite(env.tenant, child.Name) {
				child, err = env.db.Get(env.tenant, child.Name)
				if err != nil {
					return nil, err
				}
			}
			updated := false
			for colIdx := range child.Cols {
				ref := child.Cols[colIdx].ForeignKey
				if ref == nil || !strings.EqualFold(ref.Table, s.Table) || !strings.EqualFold(ref.Column, s.RenameColumnFrom) {
					continue
				}
				ref.Column = s.RenameColumnTo
				updated = true
			}
			if updated {
				child.Version++
				child.MarkDirtyFrom(-1)
				invalidateConstraintIndexes(child)
			}
		}
		t.Version++
		t.MarkDirtyFrom(-1)
		markDependentMaterializedViewsStale(env, s.Table)
	}

	return nil, nil
}
