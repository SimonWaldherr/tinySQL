package engine

import (
	"fmt"
	"strings"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// A table-local index persists both the tuple and its declared order. The
// NUL prefix separates it from ordinary SQL identifiers. Like other constraint
// indexes it has no catalog entry, so DROP INDEX cannot remove it.
const compositeUniquePrefix = "\x00unique_"
const compositePrimaryIndex = "\x00primary_key"

func compositePrimaryKey(t *storage.Table) []string {
	if idx := t.Indexes[compositePrimaryIndex]; idx != nil {
		return idx.Columns
	}
	return nil
}

func primaryKeyOrdinal(col storage.Column, composite []string) int {
	if col.Constraint == storage.PrimaryKey {
		return 1
	}
	for i, name := range composite {
		if strings.EqualFold(name, col.Name) {
			return i + 1
		}
	}
	return 0
}

// executeCreateTable handles ordinary, virtual, and CREATE TABLE AS SELECT
// tables. The SELECT is dispatched without reacquiring Execute's lock.
func executeCreateTable(env ExecEnv, s *CreateTable) (*ResultSet, error) {
	if s.IfNotExists {
		if _, err := env.db.Get(env.tenant, s.Name); err == nil {
			return nil, nil
		}
	}
	if s.VirtualTable {
		if s.Using == "fts" {
			return executeCreateFTSTable(env, s)
		}
		return executeCreateSpecializedTable(env, s)
	}
	if s.AsSelect == nil {
		if err := validateCheckConstraintSchema(s.Name, s.Cols, s.CheckConstraints); err != nil {
			return nil, err
		}
		t := storage.NewTable(s.Name, s.Cols, s.IsTemp)
		t.CheckConstraints = storage.CloneCheckConstraints(s.CheckConstraints)
		if len(s.CompositePrimaryKey) != 0 {
			if err := t.CreateSecondaryIndex(compositePrimaryIndex, s.CompositePrimaryKey, true); err != nil {
				return nil, err
			}
		}
		for i, key := range s.CompositeUnique {
			if err := t.CreateSecondaryIndex(fmt.Sprintf("%s%d", compositeUniquePrefix, i), key, true); err != nil {
				return nil, err
			}
		}
		return nil, env.db.Put(env.tenant, t)
	}
	source, err := materializeSelect(env, s.AsSelect)
	if err != nil {
		return nil, err
	}
	cols := make([]storage.Column, len(source.names))
	for i, name := range source.names {
		typ := storage.TextType
		if source.count > 0 {
			typ = inferType(source.value(0, i))
		}
		cols[i] = storage.Column{Name: name, Type: typ}
	}
	t := storage.NewTable(s.Name, cols, s.IsTemp)
	t.Rows = make([][]any, source.count)
	arena := dmlRowArena{rowsPerBlock: min(source.count, 64)}
	for i := range t.Rows {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, err
			}
		}
		row := arena.row(len(cols))
		for j := range cols {
			row[j] = source.value(i, j)
		}
		t.Rows[i] = row
	}
	if err := checkCtx(env.ctx); err != nil {
		return nil, err
	}
	return nil, env.db.Put(env.tenant, t)
}

func executeDropTable(env ExecEnv, s *DropTable) (*ResultSet, error) {
	t, err := env.db.Get(env.tenant, s.Name)
	if err != nil {
		if s.IfExists {
			return nil, nil
		}
	} else {
		invalidateConstraintIndexes(t)
		tenant := env.tenant
		if tenant == "" {
			tenant = "default"
		}
		purgeVectorCachesFor(tenant, t.Name)
		purgeGeoGridCachesFor(tenant, t.Name)
		purgeRouteGraphCachesFor(tenant, t.Name)
		// Also drop the query-result cache and FTS caches for this table.
		// Otherwise a DROP + recreate can serve stale top-K row IDs (wrong
		// rows, or a panic on an out-of-range index) and leak FTS memory.
		purgeVecQueryCacheFor(tenant, t.Name)
		purgeFTSCachesFor(tenant, t.Name)
		purgeRAGContextCachesFor(tenant, t.Name)
		purgeRAGPreFilterCachesFor(t.Name)
		purgeNumericProfilesFor(t.Name)
		env.db.Catalog().DeleteIndexesForTenantTable(env.tenant, s.Name)
	}
	return nil, env.db.Drop(env.tenant, s.Name)
}

func executeCreateIndex(env ExecEnv, s *CreateIndex) (*ResultSet, error) {
	if s.advisor != nil {
		if err := checkCtx(env.ctx); err != nil {
			return nil, err
		}
		status, _, _, reason := indexAdvisorCheck(env.db, &s.advisor.recommendation, s.advisor.options)
		if status == "covered" {
			s.advisor.covered = true
			return nil, nil
		}
		if status != "ready" {
			return nil, fmt.Errorf("index advisor: %s: %s", status, reason)
		}
	}
	schema, name := splitObjectName(s.Name)
	if strings.HasPrefix(name, "\x00") {
		return nil, fmt.Errorf("reserved index name %q", name)
	}
	if _, exists := env.db.Catalog().GetIndexForTenant(env.tenant, schema, name); exists {
		if s.IfNotExists {
			return nil, nil
		}
		return nil, fmt.Errorf("index %q already exists", s.Name)
	}
	t, err := env.db.Get(env.tenant, s.Table)
	if err != nil {
		return nil, err
	}
	for _, col := range s.Columns {
		if _, err := t.ColIndex(col); err != nil {
			return nil, err
		}
	}
	if s.Filter != storage.IndexAll && env.db.StorageMode() == storage.ModePagedIndex {
		return nil, fmt.Errorf("partial indexes are not supported by paged_index")
	}
	if err := t.CreateFilteredIndex(name, s.Columns, s.Unique, s.Filter, s.Predicate); err != nil {
		return nil, err
	}
	entry := &storage.CatalogIndex{
		Tenant: env.tenant, Schema: schema, Name: name, Table: s.Table,
		Columns: append([]string(nil), s.Columns...), Unique: s.Unique,
		Filter: s.Filter, Predicate: s.Predicate, Directions: s.Directions, CreatedAt: time.Now(),
	}
	if err := env.db.Catalog().RegisterIndexForTenant(env.tenant, entry); err != nil {
		t.DropSecondaryIndex(name)
		return nil, err
	}
	t.Version++
	// No row changed: dirty for persistence and the WAL, but keep structVersion
	// so the full-text and vector structures are not invalidated.
	t.MarkDirtyKeepingRows()
	return nil, nil
}

func executeDropIndex(env ExecEnv, s *DropIndex) (*ResultSet, error) {
	schema, name := splitObjectName(s.Name)
	idx, exists := env.db.Catalog().GetIndexForTenant(env.tenant, schema, name)
	if !exists {
		if s.IfExists {
			return nil, nil
		}
		return nil, fmt.Errorf("index %q not found", s.Name)
	}
	if s.Table != "" && !strings.EqualFold(idx.Table, s.Table) {
		return nil, fmt.Errorf("index %q is on table %q, not %q", s.Name, idx.Table, s.Table)
	}
	if t, err := env.db.Get(env.tenant, idx.Table); err == nil {
		t.DropSecondaryIndex(name)
		t.Version++
		t.MarkDirtyKeepingRows()
	}
	return nil, env.db.Catalog().DeleteIndexForTenant(env.tenant, schema, name)
}
