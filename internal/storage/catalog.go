// Package storage provides persistence primitives and metadata structures
// used by tinySQL. This file implements a lightweight in-memory system
// catalog used for introspection (tables, columns, views, functions)
// and simple job scheduling metadata.
package storage

import (
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ==================== System Catalog ====================
// Provides metadata tables for introspection and job scheduling

// TriggerTiming indicates when a trigger fires.
type TriggerTiming string

const (
	// TriggerBefore fires before the DML operation.
	TriggerBefore TriggerTiming = "BEFORE"
	// TriggerAfter fires after the DML operation.
	TriggerAfter TriggerTiming = "AFTER"
	// TriggerInsteadOf replaces the DML operation (views).
	TriggerInsteadOf TriggerTiming = "INSTEAD OF"
)

// TriggerEvent indicates what event fires the trigger.
type TriggerEvent string

const (
	// TriggerInsert fires on INSERT.
	TriggerInsert TriggerEvent = "INSERT"
	// TriggerUpdate fires on UPDATE.
	TriggerUpdate TriggerEvent = "UPDATE"
	// TriggerDelete fires on DELETE.
	TriggerDelete TriggerEvent = "DELETE"
)

// CatalogTrigger holds a stored trigger definition.
type CatalogTrigger struct {
	Name       string
	Table      string
	Timing     TriggerTiming
	Event      TriggerEvent
	ForEachRow bool
	WhenExpr   string // optional WHEN clause SQL text
	Body       string // SQL text of trigger body (semicolon-separated stmts)
	CreatedAt  time.Time
}

// catalogSchema holds the immutable definitions a BEGIN image can lend.
type catalogSchema struct {
	tables       map[string]*CatalogTable
	columns      map[string][]CatalogColumn
	views        map[string]*CatalogView
	dependencies map[string][]CatalogDependency
}

// CatalogManager manages system catalog tables (`catalog.tables`,
// `catalog.columns`, etc.) and provides thread-safe registration and
// lookup helpers used by the rest of the system for introspection and
// scheduling. CatalogManager is safe for concurrent use.
type CatalogManager struct {
	mu sync.RWMutex
	// revision counts mutations. The SQL driver's commit path reads it to
	// decide whether a transaction changed catalog-resident state — views,
	// triggers, jobs, RBAC, materialized-view freshness — and therefore has a
	// catalog to install alongside its table changes. Without it those
	// changes were silently dropped at COMMIT, since only tables were
	// merged. Every write goes through lockWrite/unlockWrite (or the RBAC
	// pair), so a newly added mutator cannot forget to bump it.
	revision atomic.Uint64
	// beginImage caches the catalog image the last BEGIN built, with the
	// revision it describes. See beginSnapshot.
	beginImage atomic.Pointer[catalogBeginImage]
	catalogSchema
	// A transaction may borrow these maps from its immutable BEGIN image.
	// Entries are replaced, so only the map directories need copying on write.
	schemaShared  bool
	mviews        map[string]*CatalogMaterializedView
	indexes       map[string]*CatalogIndex
	funcs         map[string]*CatalogFunction
	jobs          map[string]*CatalogJob
	jobRuns       []*CatalogJobHistory
	nextRun       int64
	triggers      map[string]*CatalogTrigger // keyed by trigger name
	triggerEvents map[triggerEventKey]triggerEventLists
	rbac          *rbacState // users/roles/grants; see rbac.go
	// pending is the statement rollback point waiting to be materialized. It
	// is what makes a StatementSnapshot's catalog half copy-on-write; see
	// catalogRollback in statement_snapshot.go.
	pending atomic.Pointer[catalogRollback]
}

type triggerEventKey struct {
	table string
	event TriggerEvent
}

type triggerEventLists struct {
	before []*CatalogTrigger
	after  []*CatalogTrigger
}

// lockWrite takes the catalog's write lock. Always pair it with unlockWrite:
// that is where the revision counter is bumped, which is how the SQL driver
// detects a transaction's catalog changes at COMMIT time.
//
// It is also where an armed statement rollback point copies the catalog, so
// that a statement which never mutates the catalog — which is every ordinary
// INSERT/UPDATE/DELETE — does not pay for a copy it will not use. The capture
// happens here rather than in the snapshot constructor precisely because
// every mutator funnels through this pair.
func (c *CatalogManager) lockWrite() {
	c.capturePendingRollback()
	c.mu.Lock()
}

// unlockWrite records the mutation and releases the catalog's write lock.
func (c *CatalogManager) unlockWrite() {
	c.revision.Add(1)
	c.mu.Unlock()
}

// capturePendingRollback materializes an armed rollback point before the
// caller mutates the catalog. It must run *outside* c.mu, since the copy it
// takes reads the catalog under c.mu.RLock.
func (c *CatalogManager) capturePendingRollback() {
	if c == nil {
		return
	}
	if cr := c.pending.Load(); cr != nil {
		cr.capture()
	}
}

// lockRBACWrite and unlockRBACWrite are the same pair for the RBAC sub-state,
// which has its own mutex but shares the catalog's revision counter: a GRANT
// must be committed with its transaction exactly like a CREATE VIEW.
func (c *CatalogManager) lockRBACWrite() {
	c.capturePendingRollback()
	c.rbac.mu.Lock()
}

func (c *CatalogManager) unlockRBACWrite() {
	c.revision.Add(1)
	c.rbac.mu.Unlock()
}

// Revision returns a counter that increases on every catalog mutation. It is
// only meaningful for comparison against an earlier reading of the same
// catalog instance (or of a snapshot taken from it), never across instances.
func (c *CatalogManager) Revision() uint64 {
	if c == nil {
		return 0
	}
	return c.revision.Load()
}

// setRevision restores a revision counter onto a freshly decoded catalog. A
// rollback replaces the whole CatalogManager, so without this the driver
// would see the counter jump backwards to zero and conclude that a
// transaction which had in fact changed (and then partially rolled back) the
// catalog had left it untouched.
func (c *CatalogManager) setRevision(v uint64) {
	if c == nil {
		return
	}
	c.revision.Store(v)
}

// catalogBeginImage is a catalog image together with the revision it was read
// at. The image is never modified after it is built.
type catalogBeginImage struct {
	revision uint64
	snapshot *CatalogSnapshot
}

// beginSnapshot returns the catalog's contents as an image that must be treated
// as read-only, reusing the image of the previous call while the catalog has
// not been mutated since. Every BEGIN needs one, both to build the
// transaction's private catalog and to tell at COMMIT whether the transaction
// changed it; a database whose schema is at rest was re-encoding and sorting
// the same catalog for every transaction.
//
// Every mutator bumps revision before it releases the catalog's write lock
// (unlockWrite, unlockRBACWrite), so an image is stored only when no mutation
// completed while it was read, and is handed out only while revision still has
// that value.
func (c *CatalogManager) beginSnapshot() *CatalogSnapshot {
	revision := c.revision.Load()
	if cached := c.beginImage.Load(); cached != nil && cached.revision == revision {
		return cached.snapshot
	}
	snapshot := &CatalogSnapshot{dc: catalogToDisk(c)}
	schema := &catalogSchema{
		tables:       make(map[string]*CatalogTable, len(snapshot.dc.Tables)),
		columns:      snapshot.dc.Columns,
		views:        make(map[string]*CatalogView, len(snapshot.dc.Views)),
		dependencies: groupCatalogDependencies(snapshot.dc.Dependencies),
	}
	for _, table := range snapshot.dc.Tables {
		schema.tables[table.Schema+"."+table.Name] = table
	}
	for _, view := range snapshot.dc.Views {
		schema.views[view.Schema+"."+view.Name] = view
	}
	snapshot.schema = schema
	if c.revision.Load() == revision {
		c.beginImage.Store(&catalogBeginImage{revision: revision, snapshot: snapshot})
	}
	return snapshot
}

// NewCatalogManager allocates and returns an initialized CatalogManager.
func NewCatalogManager() *CatalogManager {
	return newCatalogManager(catalogSchema{
		tables:       make(map[string]*CatalogTable),
		columns:      make(map[string][]CatalogColumn),
		views:        make(map[string]*CatalogView),
		dependencies: make(map[string][]CatalogDependency),
	}, newRBACState())
}

func newCatalogManager(schema catalogSchema, rbac *rbacState) *CatalogManager {
	return &CatalogManager{
		catalogSchema: schema,
		mviews:        make(map[string]*CatalogMaterializedView),
		indexes:       make(map[string]*CatalogIndex),
		funcs:         make(map[string]*CatalogFunction),
		jobs:          make(map[string]*CatalogJob),
		jobRuns:       make([]*CatalogJobHistory, 0),
		nextRun:       1,
		triggers:      make(map[string]*CatalogTrigger),
		triggerEvents: make(map[triggerEventKey]triggerEventLists),
		rbac:          rbac,
	}
}

// detachSchemaLocked gives a catalog writer its own map directories.
func (c *CatalogManager) detachSchemaLocked() {
	if c.schemaShared {
		c.tables = maps.Clone(c.tables)
		c.columns = maps.Clone(c.columns)
		c.views = maps.Clone(c.views)
		c.dependencies = maps.Clone(c.dependencies)
		c.schemaShared = false
	}
}

// CatalogTable represents metadata for a single table
// CatalogTable holds basic metadata for a registered table or view.
type CatalogTable struct {
	Schema    string
	Name      string
	Type      string // 'TABLE', 'VIEW', 'SYSTEM'
	RowCount  int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

// CatalogColumn represents metadata for a table column
// CatalogColumn represents a column in a catalog table including its
// position and declared data type. `DefaultValue` may be nil if none
// is defined.
type CatalogColumn struct {
	Schema       string
	TableName    string
	Name         string
	Position     int
	DataType     string
	IsNullable   bool
	DefaultValue *string
}

// CatalogView represents a saved view definition
// CatalogView stores the definition of a saved view.
type CatalogView struct {
	Schema    string
	Name      string
	SQLText   string
	CreatedAt time.Time
}

// CatalogMaterializedView stores a saved query with physical refresh metadata.
type CatalogMaterializedView struct {
	Schema             string
	Name               string
	SQLText            string
	CacheTableName     string
	StaleAfterMs       int64
	RefreshEveryMs     int64
	DailyAt            string
	Timezone           string
	WithData           bool
	InvalidateOnChange bool
	IsStale            bool
	LastRefreshAt      *time.Time
	LastDurationMs     int64
	LastError          string
	IsRefreshing       bool
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

// CatalogDependency records that one catalog object depends on another object.
type CatalogDependency struct {
	Schema          string
	ObjectName      string
	ObjectType      string
	DependsOnSchema string
	DependsOnName   string
	DependsOnType   string
	DependencyType  string
	CreatedAt       time.Time
}

// CatalogIndex stores metadata for a CREATE INDEX statement. tinySQL records
// index definitions for introspection, but the query planner does not consume
// them yet.
type CatalogIndex struct {
	Filter     IndexFilter
	Predicate  string
	Directions string // A/D per key for schema reconstruction.
	// Tenant scopes the index definition to one logical database tenant.
	// Unlike views and functions, materialized secondary indexes belong to a
	// physical tenant table, so catalog metadata must never be shared across
	// tenants with the same schema/name.
	Tenant    string
	Schema    string
	Name      string
	Table     string
	Columns   []string
	Unique    bool
	CreatedAt time.Time
}

// CatalogFunction represents metadata for scalar and table-valued functions
// CatalogFunction describes registered functions (builtin or user
// defined). `FunctionType` categorizes the function, and `Language`
// indicates the implementation origin.
type CatalogFunction struct {
	Schema          string
	Name            string
	FunctionType    string // 'SCALAR', 'TABLE', 'AGGREGATE', 'WINDOW'
	ArgTypes        []string
	ReturnType      string
	Language        string // 'BUILTIN', 'SQL', 'GO'
	IsDeterministic bool
	Description     string
}

// CatalogJob represents a scheduled job
// CatalogJob describes a scheduled job. The fields provide flexible
// scheduling options (CRON, interval, or single-run) and execution
// metadata for bookkeeping and scheduling decisions.
type CatalogJob struct {
	MaxAttempts  int   // Total attempts per run; zero means one.
	RetryDelayMs int64 // Initial retry delay; zero means 100 ms.
	Name         string
	SQLText      string
	ScheduleType string     // 'CRON', 'INTERVAL', 'ONCE'
	CronExpr     string     // For CRON schedule
	IntervalMs   int64      // For INTERVAL schedule (milliseconds)
	RunAt        *time.Time // For ONCE schedule
	Timezone     string
	Enabled      bool
	CatchUp      bool // Run missed executions
	NoOverlap    bool // Prevent concurrent runs
	MaxRuntimeMs int64
	LastRunAt    *time.Time
	NextRunAt    *time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// CatalogJobHistory records one completed, failed, skipped, or canceled job run.
type CatalogJobHistory struct {
	IdempotencyKey string
	Attempts       int
	QueuedAt       time.Time
	QueueWaitMs    int64
	StartDelayMs   int64
	RunID          int64
	JobName        string
	StartedAt      time.Time
	FinishedAt     time.Time
	DurationMs     int64
	Status         string // 'SUCCEEDED', 'FAILED', 'SKIPPED', 'CANCELED', 'REJECTED'
	ErrorMessage   string
}

// ==================== Catalog Operations ====================

// RegisterTable registers a table and its columns in the system catalog.
// The provided `cols` slice is converted to `CatalogColumn` entries and
// stored under the key `schema.name`.
func (c *CatalogManager) RegisterTable(schema, name string, cols []Column) error {
	c.lockWrite()
	defer c.unlockWrite()
	c.detachSchemaLocked()

	key := schema + "." + name
	c.tables[key] = &CatalogTable{
		Schema:    schema,
		Name:      name,
		Type:      "TABLE",
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	// Register columns
	catalogCols := make([]CatalogColumn, len(cols))
	for i, col := range cols {
		var defaultValue *string
		if col.HasDefault {
			v := catalogDefaultValue(col.DefaultValue)
			if col.DefaultTimestamp {
				v = "CURRENT_TIMESTAMP"
			}
			defaultValue = &v
		}
		catalogCols[i] = CatalogColumn{
			Schema:       schema,
			TableName:    name,
			Name:         col.Name,
			Position:     i + 1,
			DataType:     columnDeclaredType(col),
			IsNullable:   !col.NotNull && col.Constraint != PrimaryKey,
			DefaultValue: defaultValue,
		}
	}
	c.columns[key] = catalogCols

	return nil
}

func columnDeclaredType(col Column) string {
	if col.DeclaredType != "" {
		return col.DeclaredType
	}
	return col.Type.String()
}

func catalogDefaultValue(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	case []byte:
		return "X'" + fmt.Sprintf("%X", x) + "'"
	default:
		return fmt.Sprint(x)
	}
}

// RegisterView registers a view definition under `schema.name`.
func (c *CatalogManager) RegisterView(schema, name, sqlText string) error {
	c.lockWrite()
	defer c.unlockWrite()
	c.detachSchemaLocked()

	key := schema + "." + name
	now := time.Now()
	c.views[key] = &CatalogView{
		Schema:    schema,
		Name:      name,
		SQLText:   sqlText,
		CreatedAt: now,
	}
	c.tables[key] = &CatalogTable{
		Schema:    schema,
		Name:      name,
		Type:      "VIEW",
		CreatedAt: now,
		UpdatedAt: now,
	}

	return nil
}

// DeleteView removes a view definition and its catalog table entry.
func (c *CatalogManager) DeleteView(schema, name string) error {
	c.lockWrite()
	defer c.unlockWrite()
	key := schema + "." + name
	if _, ok := c.views[key]; !ok {
		return fmt.Errorf("view %q not found", name)
	}
	c.detachSchemaLocked()
	delete(c.views, key)
	delete(c.tables, key)
	delete(c.columns, key)
	delete(c.dependencies, key)
	return nil
}

// GetView retrieves a view definition by schema and name.
func (c *CatalogManager) GetView(schema, name string) (*CatalogView, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	v, ok := c.views[schema+"."+name]
	if !ok {
		return nil, false
	}
	cp := *v
	return &cp, true
}

// RegisterMaterializedView registers or updates a materialized view definition.
func (c *CatalogManager) RegisterMaterializedView(mv *CatalogMaterializedView) error {
	if mv == nil || mv.Name == "" {
		return fmt.Errorf("materialized view name cannot be empty")
	}
	c.lockWrite()
	defer c.unlockWrite()
	c.detachSchemaLocked()
	if mv.Schema == "" {
		mv.Schema = "main"
	}
	key := mv.Schema + "." + mv.Name
	now := time.Now()
	if existing := c.mviews[key]; existing != nil && !existing.CreatedAt.IsZero() && mv.CreatedAt.IsZero() {
		mv.CreatedAt = existing.CreatedAt
	}
	if mv.CreatedAt.IsZero() {
		mv.CreatedAt = now
	}
	mv.UpdatedAt = now
	if mv.CacheTableName == "" {
		mv.CacheTableName = "__mv_" + strings.ToLower(mv.Name)
	}
	cp := *mv
	c.mviews[key] = &cp
	c.tables[key] = &CatalogTable{
		Schema:    mv.Schema,
		Name:      mv.Name,
		Type:      "MATERIALIZED VIEW",
		CreatedAt: mv.CreatedAt,
		UpdatedAt: now,
	}
	return nil
}

// DeleteMaterializedView removes a materialized view definition.
func (c *CatalogManager) DeleteMaterializedView(schema, name string) error {
	c.lockWrite()
	defer c.unlockWrite()
	key := schema + "." + name
	if _, ok := c.mviews[key]; !ok {
		return fmt.Errorf("materialized view %q not found", name)
	}
	c.detachSchemaLocked()
	delete(c.mviews, key)
	delete(c.tables, key)
	delete(c.columns, key)
	delete(c.dependencies, key)
	return nil
}

// GetMaterializedView retrieves a materialized view definition by schema/name.
func (c *CatalogManager) GetMaterializedView(schema, name string) (*CatalogMaterializedView, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	mv, ok := c.mviews[schema+"."+name]
	if !ok {
		return nil, false
	}
	cp := *mv
	return &cp, true
}

// GetMaterializedViews returns all materialized view definitions.
func (c *CatalogManager) GetMaterializedViews() []*CatalogMaterializedView {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*CatalogMaterializedView, 0, len(c.mviews))
	for _, mv := range c.mviews {
		cp := *mv
		out = append(out, &cp)
	}
	return out
}

// HasMaterializedViews reports whether any materialized view is registered.
//
// It exists for the DML path, which asks after every successful mutating
// statement whether that statement invalidated a materialized view. Databases
// with none — the overwhelming majority — should not pay for splitting the
// table name and building a dependency key to find that out.
func (c *CatalogManager) HasMaterializedViews() bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.mviews) > 0
}

// TryBeginMaterializedViewRefresh marks a materialized view as refreshing.
func (c *CatalogManager) TryBeginMaterializedViewRefresh(schema, name string) bool {
	c.lockWrite()
	defer c.unlockWrite()
	mv := c.mviews[schema+"."+name]
	if mv == nil || mv.IsRefreshing {
		return false
	}
	mv.IsRefreshing = true
	mv.UpdatedAt = time.Now()
	return true
}

// FinishMaterializedViewRefresh updates refresh bookkeeping.
func (c *CatalogManager) FinishMaterializedViewRefresh(schema, name string, refreshedAt time.Time, durationMs int64, rowCount int64, errMsg string) error {
	c.lockWrite()
	defer c.unlockWrite()
	mv := c.mviews[schema+"."+name]
	if mv == nil {
		return fmt.Errorf("materialized view %q not found", name)
	}
	mv.IsRefreshing = false
	mv.LastDurationMs = durationMs
	mv.LastError = errMsg
	if errMsg == "" {
		mv.LastRefreshAt = &refreshedAt
		mv.IsStale = false
	}
	mv.UpdatedAt = time.Now()
	key := schema + "." + name
	if t := c.tables[key]; t != nil {
		c.detachSchemaLocked()
		cp := *t
		cp.RowCount = rowCount
		cp.UpdatedAt = mv.UpdatedAt
		c.tables[key] = &cp
	}
	return nil
}

// SetDependencies replaces the dependency list for a catalog object.
func (c *CatalogManager) SetDependencies(schema, objectName, objectType string, deps []CatalogDependency) {
	c.lockWrite()
	defer c.unlockWrite()
	c.detachSchemaLocked()
	key := schema + "." + objectName
	if len(deps) == 0 {
		delete(c.dependencies, key)
		return
	}
	now := time.Now()
	out := make([]CatalogDependency, 0, len(deps))
	for _, dep := range deps {
		if dep.Schema == "" {
			dep.Schema = schema
		}
		if dep.ObjectName == "" {
			dep.ObjectName = objectName
		}
		if dep.ObjectType == "" {
			dep.ObjectType = objectType
		}
		if dep.DependsOnSchema == "" {
			dep.DependsOnSchema = "main"
		}
		if dep.DependsOnType == "" {
			dep.DependsOnType = "UNKNOWN"
		}
		if dep.DependencyType == "" {
			dep.DependencyType = "NORMAL"
		}
		if dep.CreatedAt.IsZero() {
			dep.CreatedAt = now
		}
		out = append(out, dep)
	}
	c.dependencies[key] = out
}

// GetDependencies returns all recorded catalog dependencies.
func (c *CatalogManager) GetDependencies() []CatalogDependency {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]CatalogDependency, 0)
	for _, deps := range c.dependencies {
		out = append(out, deps...)
	}
	return out
}

// RegisterIndex stores index metadata in the default tenant. New engine code
// should use RegisterIndexForTenant so tenant ownership is explicit.
func (c *CatalogManager) RegisterIndex(idx *CatalogIndex) error {
	tenant := "default"
	if idx != nil && idx.Tenant != "" {
		tenant = idx.Tenant
	}
	return c.RegisterIndexForTenant(tenant, idx)
}

// RegisterIndexForTenant stores index metadata for one tenant. If an index
// with the same tenant/schema/name exists, it is replaced.
func (c *CatalogManager) RegisterIndexForTenant(tenant string, idx *CatalogIndex) error {
	if idx == nil || idx.Name == "" {
		return fmt.Errorf("index name cannot be empty")
	}
	if idx.Table == "" {
		return fmt.Errorf("index table cannot be empty")
	}
	c.lockWrite()
	defer c.unlockWrite()
	if idx.Schema == "" {
		idx.Schema = "main"
	}
	if idx.CreatedAt.IsZero() {
		idx.CreatedAt = time.Now()
	}
	cp := *idx
	cp.Tenant = normalizeCatalogTenant(tenant)
	cp.Columns = append([]string(nil), idx.Columns...)
	c.indexes[catalogIndexKey(cp.Tenant, cp.Schema, cp.Name)] = &cp
	return nil
}

// DeleteIndex removes an index definition from the default tenant. New engine
// code should use DeleteIndexForTenant so tenant ownership is explicit.
func (c *CatalogManager) DeleteIndex(schema, name string) error {
	return c.DeleteIndexForTenant("default", schema, name)
}

// DeleteIndexForTenant removes a stored index definition from one tenant.
func (c *CatalogManager) DeleteIndexForTenant(tenant, schema, name string) error {
	c.lockWrite()
	defer c.unlockWrite()
	key := catalogIndexKey(tenant, schema, name)
	if _, ok := c.indexes[key]; !ok {
		return fmt.Errorf("index %q not found", name)
	}
	delete(c.indexes, key)
	return nil
}

// DeleteIndexesForTable removes default-tenant indexes registered for a
// table. New engine code should use DeleteIndexesForTenantTable.
func (c *CatalogManager) DeleteIndexesForTable(table string) {
	c.DeleteIndexesForTenantTable("default", table)
}

// DeleteIndexesForTenantTable removes all indexes registered for a table in
// one tenant only.
func (c *CatalogManager) DeleteIndexesForTenantTable(tenant, table string) {
	c.lockWrite()
	defer c.unlockWrite()
	for key, idx := range c.indexes {
		if idx.Tenant != "" && normalizeCatalogTenant(idx.Tenant) == normalizeCatalogTenant(tenant) && strings.EqualFold(idx.Table, table) {
			delete(c.indexes, key)
		}
	}
}

// RenameIndexColumnForTenant updates the introspection definition of every
// index on one table. Materialized index entries live on storage.Table and are
// updated by Table.RenameColumn; this method keeps sys.indexes and persistence
// metadata in step with that physical change.
func (c *CatalogManager) RenameIndexColumnForTenant(tenant, table, from, to string) {
	c.lockWrite()
	defer c.unlockWrite()
	for _, idx := range c.indexes {
		if normalizeCatalogTenant(idx.Tenant) != normalizeCatalogTenant(tenant) || !strings.EqualFold(idx.Table, table) {
			continue
		}
		for i, column := range idx.Columns {
			if strings.EqualFold(column, from) {
				idx.Columns[i] = to
			}
		}
	}
}

// GetIndex retrieves a default-tenant index definition by schema and name.
// New engine code should use GetIndexForTenant.
func (c *CatalogManager) GetIndex(schema, name string) (*CatalogIndex, bool) {
	return c.GetIndexForTenant("default", schema, name)
}

// GetIndexForTenant retrieves one tenant's index definition by schema and
// name. Legacy unscoped catalog records intentionally do not match: guessing
// their owner would let one tenant read or delete another tenant's metadata.
func (c *CatalogManager) GetIndexForTenant(tenant, schema, name string) (*CatalogIndex, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	idx, ok := c.indexes[catalogIndexKey(tenant, schema, name)]
	if !ok {
		return nil, false
	}
	cp := *idx
	cp.Columns = append([]string(nil), idx.Columns...)
	return &cp, true
}

// GetIndexes returns all registered index definitions, including legacy
// unscoped records. It exists for administrative callers; query execution
// and virtual tables must use GetIndexesForTenant.
func (c *CatalogManager) GetIndexes() []*CatalogIndex {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*CatalogIndex, 0, len(c.indexes))
	for _, idx := range c.indexes {
		cp := *idx
		cp.Columns = append([]string(nil), idx.Columns...)
		out = append(out, &cp)
	}
	return out
}

// GetIndexesForTenant returns only index definitions owned by tenant. Legacy
// records with an empty tenant are deliberately excluded rather than being
// guessed as a particular tenant.
func (c *CatalogManager) GetIndexesForTenant(tenant string) []*CatalogIndex {
	c.mu.RLock()
	defer c.mu.RUnlock()
	normalizedTenant := normalizeCatalogTenant(tenant)
	out := make([]*CatalogIndex, 0)
	for _, idx := range c.indexes {
		if idx.Tenant == "" || normalizeCatalogTenant(idx.Tenant) != normalizedTenant {
			continue
		}
		cp := *idx
		cp.Columns = append([]string(nil), idx.Columns...)
		out = append(out, &cp)
	}
	return out
}

func normalizeCatalogTenant(tenant string) string {
	tenant = strings.TrimSpace(tenant)
	if tenant == "" {
		return "default"
	}
	return strings.ToLower(tenant)
}

func catalogIndexKey(tenant, schema, name string) string {
	if schema == "" {
		schema = "main"
	}
	return normalizeCatalogTenant(tenant) + "\x00" + strings.ToLower(schema) + "\x00" + strings.ToLower(name)
}

func legacyCatalogIndexKey(schema, name string) string {
	if schema == "" {
		schema = "main"
	}
	return "\x00legacy\x00" + strings.ToLower(schema) + "\x00" + strings.ToLower(name)
}

// MarkMaterializedViewsStaleByDependency marks opt-in materialized views stale
// when they depend on the changed object. It returns the affected view names.
func (c *CatalogManager) MarkMaterializedViewsStaleByDependency(schema, changedName string) []string {
	changedKey := strings.ToLower(schema + "." + changedName)
	// Every successful mutating statement calls this, and almost none of them
	// has an opt-in materialized view depending on the table it wrote. Settle
	// that under the read lock first. Taking the write lock unconditionally
	// made every INSERT/UPDATE/DELETE in the process queue behind one mutex,
	// bump the revision counter (which makes the SQL driver's COMMIT path run
	// a full catalog copy and deep-compare for every transaction), and — once
	// the statement rollback point became copy-on-write — take the very
	// catalog copy this exists to avoid.
	if !c.anyMaterializedViewDependsOn(changedKey) {
		return nil
	}
	c.lockWrite()
	defer c.unlockWrite()
	affected := make([]string, 0)
	for key, mv := range c.mviews {
		if !mv.InvalidateOnChange {
			continue
		}
		for _, dep := range c.dependencies[key] {
			depKey := strings.ToLower(dep.DependsOnSchema + "." + dep.DependsOnName)
			if depKey != changedKey {
				continue
			}
			mv.IsStale = true
			mv.UpdatedAt = time.Now()
			affected = append(affected, mv.Name)
			break
		}
	}
	return affected
}

// anyMaterializedViewDependsOn reports whether any opt-in materialized view
// declares a dependency on changedKey *and is not already stale*, i.e. whether
// MarkMaterializedViewsStaleByDependency would actually change anything. It
// visits exactly the entries that function's loop does, under the read lock
// and without allocating.
//
// Skipping views that are already stale matters as much as skipping databases
// with none: mv.IsStale is set unconditionally, so without this check a
// database whose view went stale on its first write would take the catalog's
// write lock — and, through it, the copy-on-write catalog snapshot — on every
// single mutating statement from then on, forever.
func (c *CatalogManager) anyMaterializedViewDependsOn(changedKey string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for key, mv := range c.mviews {
		if !mv.InvalidateOnChange || mv.IsStale {
			continue
		}
		for _, dep := range c.dependencies[key] {
			if strings.ToLower(dep.DependsOnSchema+"."+dep.DependsOnName) == changedKey {
				return true
			}
		}
	}
	return false
}

// RegisterFunction registers or updates a function's metadata.
func (c *CatalogManager) RegisterFunction(fn *CatalogFunction) error {
	c.lockWrite()
	defer c.unlockWrite()

	key := fn.Schema + "." + fn.Name
	c.funcs[key] = fn
	return nil
}

// RegisterJob adds a new scheduled job or updates an existing entry.
// Job names must be non-empty.
func (c *CatalogManager) RegisterJob(job *CatalogJob) error {
	c.lockWrite()
	defer c.unlockWrite()

	if job.Name == "" {
		return fmt.Errorf("job name cannot be empty")
	}

	job.UpdatedAt = time.Now()
	if c.jobs[job.Name] == nil {
		job.CreatedAt = time.Now()
	}

	copy := cloneScheduledJob(job)
	c.jobs[job.Name] = &copy
	return nil
}

// GetJob retrieves a job by name, returning an error if not found.
func (c *CatalogManager) GetJob(name string) (*CatalogJob, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	job, ok := c.jobs[name]
	if !ok {
		return nil, fmt.Errorf("job %q not found", name)
	}
	copy := cloneScheduledJob(job)
	return &copy, nil
}

// ListJobs returns a slice containing all registered jobs.
func (c *CatalogManager) ListJobs() []*CatalogJob {
	c.mu.RLock()
	defer c.mu.RUnlock()

	jobs := make([]*CatalogJob, 0, len(c.jobs))
	for _, job := range c.jobs {
		copy := cloneScheduledJob(job)
		jobs = append(jobs, &copy)
	}
	return jobs
}

// ListEnabledJobs returns only jobs whose `Enabled` flag is true.
func (c *CatalogManager) ListEnabledJobs() []*CatalogJob {
	c.mu.RLock()
	defer c.mu.RUnlock()

	jobs := make([]*CatalogJob, 0)
	for _, job := range c.jobs {
		if job.Enabled {
			copy := cloneScheduledJob(job)
			jobs = append(jobs, &copy)
		}
	}
	return jobs
}

// dueIntervalJobs copies only definitions the interval poll can submit. CRON
// runs separately, and a poll with no due work needs no temporary job list.
func (c *CatalogManager) dueIntervalJobs(now time.Time) []*CatalogJob {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var jobs []*CatalogJob
	for _, job := range c.jobs {
		if !job.Enabled || (job.ScheduleType != "INTERVAL" && job.ScheduleType != "ONCE") ||
			job.NextRunAt == nil || now.Before(*job.NextRunAt) {
			continue
		}
		copy := cloneScheduledJob(job)
		jobs = append(jobs, &copy)
	}
	return jobs
}

// UpdateJobRuntime updates runtime bookkeeping fields for a named job.
// It sets `LastRunAt`, `NextRunAt` and marks the job as recently updated.
func (c *CatalogManager) UpdateJobRuntime(name string, lastRun, nextRun time.Time) error {
	return c.UpdateJobRuntimePtr(name, lastRun, &nextRun)
}

// UpdateJobRuntimePtr updates runtime bookkeeping fields for a named job.
// Passing nil for nextRun clears NextRunAt, which is expected for completed
// one-shot jobs.
func (c *CatalogManager) UpdateJobRuntimePtr(name string, lastRun time.Time, nextRun *time.Time) error {
	c.lockWrite()
	defer c.unlockWrite()

	job, ok := c.jobs[name]
	if !ok {
		return fmt.Errorf("job %q not found", name)
	}

	job.LastRunAt = &lastRun
	if nextRun == nil {
		job.NextRunAt = nil
	} else {
		copy := *nextRun
		job.NextRunAt = &copy
	}
	job.UpdatedAt = time.Now()
	return nil
}

// DeleteJob removes a job from the catalog, returning an error when the
// job does not exist.
func (c *CatalogManager) DeleteJob(name string) error {
	c.lockWrite()
	defer c.unlockWrite()

	if _, ok := c.jobs[name]; !ok {
		return fmt.Errorf("job %q not found", name)
	}

	delete(c.jobs, name)
	return nil
}

// ReserveJobRunID allocates a run identifier before execution starts.
func (c *CatalogManager) ReserveJobRunID() int64 {
	c.lockWrite()
	defer c.unlockWrite()
	id := c.nextRun
	c.nextRun++
	return id
}

// AddJobHistory appends a job execution history row and assigns a run id.
func (c *CatalogManager) AddJobHistory(run *CatalogJobHistory) error {
	c.lockWrite()
	defer c.unlockWrite()

	if run == nil {
		return fmt.Errorf("job history cannot be nil")
	}
	if run.JobName == "" {
		return fmt.Errorf("job history job name cannot be empty")
	}
	cp := *run
	if cp.RunID == 0 {
		cp.RunID = c.nextRun
		c.nextRun++
	} else if cp.RunID >= c.nextRun {
		c.nextRun = cp.RunID + 1
	}
	c.jobRuns = append(c.jobRuns, &cp)
	return nil
}

// ListJobHistory returns all job execution history rows.
func (c *CatalogManager) ListJobHistory() []*CatalogJobHistory {
	c.mu.RLock()
	defer c.mu.RUnlock()

	runs := make([]*CatalogJobHistory, 0, len(c.jobRuns))
	for _, run := range c.jobRuns {
		cp := *run
		runs = append(runs, &cp)
	}
	return runs
}

// GetTables returns a slice with metadata for all registered tables and
// views.
func (c *CatalogManager) GetTables() []*CatalogTable {
	c.mu.RLock()
	defer c.mu.RUnlock()

	tables := make([]*CatalogTable, 0, len(c.tables))
	copies := make([]CatalogTable, len(c.tables))
	for _, t := range c.tables {
		i := len(tables)
		copies[i] = *t
		tables = append(tables, &copies[i])
	}
	return tables
}

// GetFunctions returns metadata for all registered functions.
func (c *CatalogManager) GetFunctions() []*CatalogFunction {
	c.mu.RLock()
	defer c.mu.RUnlock()

	funcs := make([]*CatalogFunction, 0, len(c.funcs))
	for _, f := range c.funcs {
		funcs = append(funcs, f)
	}
	return funcs
}

// GetViews returns metadata for all registered views.
func (c *CatalogManager) GetViews() []*CatalogView {
	c.mu.RLock()
	defer c.mu.RUnlock()

	views := make([]*CatalogView, 0, len(c.views))
	copies := make([]CatalogView, len(c.views))
	for _, v := range c.views {
		i := len(views)
		copies[i] = *v
		views = append(views, &copies[i])
	}
	return views
}

// GetAllColumns aggregates and returns columns registered for every
// table in the catalog. The returned slice is a concatenation of the
// internal per-table column lists.
func (c *CatalogManager) GetAllColumns() []CatalogColumn {
	c.mu.RLock()
	defer c.mu.RUnlock()

	cols := make([]CatalogColumn, 0)
	for _, list := range c.columns {
		cols = append(cols, list...)
	}
	copyColumnDefaults(cols)
	return cols
}

// GetColumns returns the column metadata for `schema.tableName`. If the
// table is unknown an empty slice is returned.
func (c *CatalogManager) GetColumns(schema, tableName string) []CatalogColumn {
	c.mu.RLock()
	defer c.mu.RUnlock()

	key := schema + "." + tableName
	cols := append([]CatalogColumn(nil), c.columns[key]...)
	copyColumnDefaults(cols)
	return cols
}

func copyColumnDefaults(cols []CatalogColumn) {
	for i := range cols {
		if v := cols[i].DefaultValue; v != nil {
			value := *v
			cols[i].DefaultValue = &value
		}
	}
}

// RegisterTrigger stores a trigger definition in the catalog. If a trigger with
// the same name already exists it is replaced.
func (c *CatalogManager) RegisterTrigger(t *CatalogTrigger) error {
	if t == nil || t.Name == "" {
		return fmt.Errorf("trigger name cannot be empty")
	}
	c.lockWrite()
	defer c.unlockWrite()
	if t.CreatedAt.IsZero() {
		t.CreatedAt = time.Now()
	}
	if old := c.triggers[t.Name]; old != nil {
		c.removeTriggerEventLocked(old)
	}
	c.triggers[t.Name] = t
	c.addTriggerEventLocked(t)
	return nil
}

// DropTrigger removes a named trigger from the catalog. It returns an error
// when the trigger does not exist.
func (c *CatalogManager) DropTrigger(name string) error {
	c.lockWrite()
	defer c.unlockWrite()
	trigger, ok := c.triggers[name]
	if !ok {
		return fmt.Errorf("trigger %q not found", name)
	}
	c.removeTriggerEventLocked(trigger)
	delete(c.triggers, name)
	return nil
}

// GetTriggers returns all triggers for the given table, timing, and event.
func (c *CatalogManager) GetTriggers(table string, timing TriggerTiming, event TriggerEvent) []*CatalogTrigger {
	c.mu.RLock()
	defer c.mu.RUnlock()
	lists := c.triggerEvents[triggerEventKey{table: strings.ToLower(table), event: event}]
	if timing == TriggerBefore {
		return lists.before
	}
	if timing == TriggerAfter {
		return lists.after
	}
	return nil
}

// GetTriggersForEvent returns the BEFORE and AFTER row-trigger lists for one
// table/event pair while holding the catalog lock only once. DML executors
// resolve both timings together before entering their row loop, avoiding two
// full catalog scans per statement and any lookup work per affected row.
func (c *CatalogManager) GetTriggersForEvent(table string, event TriggerEvent) (before, after []*CatalogTrigger) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	lists := c.triggerEvents[triggerEventKey{table: strings.ToLower(table), event: event}]
	return lists.before, lists.after
}

func (c *CatalogManager) addTriggerEventLocked(trigger *CatalogTrigger) {
	key := triggerEventKey{table: strings.ToLower(trigger.Table), event: trigger.Event}
	lists := c.triggerEvents[key]
	switch trigger.Timing {
	case TriggerBefore:
		lists.before = append(append([]*CatalogTrigger(nil), lists.before...), trigger)
	case TriggerAfter:
		lists.after = append(append([]*CatalogTrigger(nil), lists.after...), trigger)
	}
	c.triggerEvents[key] = lists
}

func (c *CatalogManager) removeTriggerEventLocked(trigger *CatalogTrigger) {
	key := triggerEventKey{table: strings.ToLower(trigger.Table), event: trigger.Event}
	lists := c.triggerEvents[key]
	remove := func(in []*CatalogTrigger) []*CatalogTrigger {
		out := make([]*CatalogTrigger, 0, len(in))
		for _, candidate := range in {
			if candidate.Name != trigger.Name {
				out = append(out, candidate)
			}
		}
		return out
	}
	lists.before = remove(lists.before)
	lists.after = remove(lists.after)
	if len(lists.before) == 0 && len(lists.after) == 0 {
		delete(c.triggerEvents, key)
	} else {
		c.triggerEvents[key] = lists
	}
}

// ListTriggers returns all registered trigger definitions.
func (c *CatalogManager) ListTriggers() []*CatalogTrigger {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*CatalogTrigger, 0, len(c.triggers))
	for _, t := range c.triggers {
		out = append(out, t)
	}
	return out
}

// Catalog returns the CatalogManager attached to the DB, creating one
// lazily if necessary. The catalog is reached by every SQL statement for
// RBAC checks, so its one-time construction must be synchronized when a
// database/sql connector opens several physical reader connections at once.
func (db *DB) Catalog() *CatalogManager {
	db.catalogMu.RLock()
	catalog := db.catalog
	db.catalogMu.RUnlock()
	if catalog != nil {
		return catalog
	}
	db.catalogMu.Lock()
	defer db.catalogMu.Unlock()
	if db.catalog == nil {
		db.catalog = NewCatalogManager()
	}
	return db.catalog
}

// setCatalog installs a fully decoded catalog while loading a database. It is
// deliberately private: callers that need the active catalog use Catalog(),
// which gives them a stable, concurrency-safe instance.
func (db *DB) setCatalog(catalog *CatalogManager) {
	db.catalogMu.Lock()
	db.catalog = catalog
	db.catalogMu.Unlock()
}

// AdoptCatalog installs a catalog produced elsewhere as this database's own.
// The SQL driver calls it at COMMIT to publish the catalog work a transaction
// did on its private copy — creating a view or trigger, granting a permission,
// marking a materialized view stale. Those changes are not table data and so
// are invisible to ApplyWALChanges; before this existed they were silently
// discarded by a successful commit.
//
// The caller is responsible for having established that no concurrent change
// is being overwritten (see conn.commitTx's revision check). The revision
// counter is carried forward so it stays monotonic for the next comparison.
func (db *DB) AdoptCatalog(catalog *CatalogManager) {
	if db == nil || catalog == nil {
		return
	}
	current := db.Catalog().Revision()
	if catalog.Revision() <= current {
		catalog.setRevision(current + 1)
	}
	db.setCatalog(catalog)
}

// StartJobScheduler starts the database job scheduler with the given executor.
// A replacement executor applies to runs starting after the update.
func (db *DB) StartJobScheduler(executor JobExecutor) error {
	db.mu.Lock()
	if db.scheduler == nil {
		db.scheduler = NewScheduler(db, executor)
	} else {
		db.scheduler.mu.Lock()
		db.scheduler.executor = executor
		db.scheduler.mu.Unlock()
	}
	scheduler := db.scheduler
	db.mu.Unlock()
	return scheduler.Start()
}

// StopJobScheduler stops the database job scheduler if it is running.
func (db *DB) StopJobScheduler() {
	db.mu.Lock()
	scheduler := db.scheduler
	db.scheduler = nil
	db.mu.Unlock()
	if scheduler != nil {
		scheduler.Stop()
	}
}

// RestartJobScheduler restarts the database job scheduler with the executor.
func (db *DB) RestartJobScheduler(executor JobExecutor) error {
	db.StopJobScheduler()
	return db.StartJobScheduler(executor)
}

// JobScheduler returns the active database job scheduler, if any.
func (db *DB) JobScheduler() *Scheduler {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.scheduler
}

// RegisterJob registers a job and refreshes the live scheduler when present.
func (db *DB) RegisterJob(job *CatalogJob) error {
	db.mu.RLock()
	scheduler := db.scheduler
	db.mu.RUnlock()
	if scheduler != nil {
		if err := scheduler.UpsertJob(job); err != nil {
			return err
		}
		return db.saveBackendCatalog()
	}
	if err := db.Catalog().RegisterJob(job); err != nil {
		return err
	}
	return db.saveBackendCatalog()
}

// DeleteJob deletes a job and unschedules/cancels it when present.
func (db *DB) DeleteJob(name string) error {
	db.mu.RLock()
	scheduler := db.scheduler
	db.mu.RUnlock()
	if scheduler != nil {
		if err := scheduler.RemoveJob(name); err != nil {
			return err
		}
		return db.saveBackendCatalog()
	}
	if err := db.Catalog().DeleteJob(name); err != nil {
		return err
	}
	return db.saveBackendCatalog()
}
