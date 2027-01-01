package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type singleInsertExecution struct {
	plan     dmlPlan
	snapshot storage.StatementSnapshot
	wal      statementWAL
}

var singleInsertExecutionPool = sync.Pool{
	New: func() any { return new(singleInsertExecution) },
}

// executeStatement owns the statement-level infrastructure: authorization,
// content locking, atomic-DML rollback, panic isolation, auditing, and WAL
// finalization. Keeping it separate from execStmt lets statement handlers
// focus exclusively on their SQL semantics.
func executeStatement(ctx context.Context, db *storage.DB, tenant string, stmt Statement) (rs *ResultSet, err error) {
	return executeStatementWithColumns(ctx, db, tenant, stmt, nil)
}

// columns affects only the outermost result. Nested SELECTs keep Row maps, and
// both public result formats share authorization, locks, recovery and auditing.
func executeStatementWithColumns(ctx context.Context, db *storage.DB, tenant string, stmt Statement, columns *ColumnarResultSet) (rs *ResultSet, err error) {
	return executeStatementWithColumnsAndProfile(ctx, db, tenant, stmt, columns, nil)
}

func executeStatementWithColumnsAndProfile(ctx context.Context, db *storage.DB, tenant string, stmt Statement, columns *ColumnarResultSet, profile *queryProfile) (rs *ResultSet, err error) {
	return executeStatementGuarded(ctx, db, tenant, stmt, columns, profile, nil, true, driverOutput{})
}

// ExecuteWithReadGuard also holds the database/sql driver's read lock. Flat
// vector scoring can temporarily release both locks in reverse order.
func ExecuteWithReadGuard(ctx context.Context, db *storage.DB, tenant string, stmt Statement, guard *sync.RWMutex) (*ResultSet, error) {
	guard.RLock()
	defer guard.RUnlock()
	return executeStatementGuarded(ctx, db, tenant, stmt, nil, nil, guard, false, driverOutput{})
}

// ExecuteColumnarWithReadGuard gives the SQL driver a positional result for
// eligible SELECTs. Other plans return the ordinary row result.
func ExecuteColumnarWithReadGuard(ctx context.Context, db *storage.DB, tenant string, stmt *Select, guard *sync.RWMutex) (*ResultSet, *ColumnarResultSet, error) {
	return QueryColumnarWithReadGuard(ctx, db, tenant, stmt, guard, nil)
}

// QueryColumnarWithReadGuard allows the SQL driver to refill the result
// columns after consuming a batch. Other callers always get a full result.
func QueryColumnarWithReadGuard(ctx context.Context, db *storage.DB, tenant string, stmt *Select, guard *sync.RWMutex, cursor **SequenceCursor) (*ResultSet, *ColumnarResultSet, error) {
	guard.RLock()
	defer guard.RUnlock()
	var columns ColumnarResultSet
	rs, err := executeStatementGuarded(ctx, db, tenant, stmt, &columns, nil, guard, false, driverOutput{cursor: cursor})
	if err != nil || rs != nil {
		return rs, nil, err
	}
	return nil, &columns, nil
}

func executeStatementGuarded(ctx context.Context, db *storage.DB, tenant string, stmt Statement, columns *ColumnarResultSet, profile *queryProfile, guard *sync.RWMutex, transposeFallback bool, output driverOutput) (rs *ResultSet, err error) {
	// ExecuteWithProfile starts the root as the collector's first stage.
	const rootID = 1
	var notifyTables []storage.TableRef
	auditStmt := stmt
	var flush *FlushInserts
	var stage *storage.Table
	var stageOwner string
	if err := checkPermission(ctx, db, stmt); err != nil {
		recordAudit(ctx, db, tenant, stmt, err)
		return nil, err
	}
	if explain, ok := stmt.(*Explain); ok && explain.Analyze && isCachedInsertCommand(explain.Statement) {
		return nil, fmt.Errorf("cached insert commands are not supported by EXPLAIN ANALYZE")
	}

	// A CALL's procedure is resolved once here rather than separately by
	// every classification below (and again by executeCallProcedure): the
	// registry is live and RegisterStoredProcedureWithOptions can replace a
	// procedure's options at any moment, so independent lookups could
	// disagree with each other mid-statement -- e.g. the lock choice below
	// sees ReadOnly:true from an about-to-be-replaced registration while
	// dispatch later sees the replacement's ReadOnly:false and runs a
	// mutating handler under only a shared read lock.
	var procedure *storedProcedure
	if call, ok := statementCallProcedure(stmt); ok {
		if proc, ok := lookupStoredProcedure(call.Name); ok {
			procedure = &proc
		}
	}

	readOnly := isReadOnlyStatementWithProc(stmt, procedure)
	var lockPhase, preparePhase *queryPhase
	if profile != nil {
		detail := "exclusive content lock"
		if readOnly {
			detail = "shared content lock"
		}
		lockPhase = profile.start(rootID, "LOCK", detail)
	}
	if readOnly {
		db.LockContentForRead()
		defer db.UnlockContentForRead()
		if lockPhase != nil {
			lockPhase.finish(0)
		}
	} else {
		db.LockContentForWrite()
		defer func() { db.UnlockContentForWriteTables(notifyTables) }()
		if err := db.CheckOpenForWrite(); err != nil {
			notifyTables = []storage.TableRef{}
			return nil, err
		}
		if err := checkWriteAccess(db, tenant, stmt); err != nil {
			notifyTables = []storage.TableRef{}
			recordAudit(ctx, db, tenant, stmt, err)
			return nil, err
		}
		if lockPhase != nil {
			lockPhase.finish(0)
			preparePhase = profile.start(rootID, "PREPARE", "write plan and rollback state")
		}
		if isCachedInsertCommand(stmt) {
			// Private staging tables never appear in transaction shadows.
			notifyTables = []storage.TableRef{}
			if _, ambient := db.AmbientWALTx(); db.IsShadow() || ambient {
				return nil, fmt.Errorf("cached insert commands require autocommit")
			}
			flush, _ = stmt.(*FlushInserts)
			if flush == nil {
				if preparePhase != nil {
					preparePhase.finish(0)
				}
				return executeInsertBufferOnly(ctx, db, tenant, stmt)
			}
			stageOwner = insertCacheOwner(ctx)
			stage = db.StagedInsertTable(tenant, flush.Table, stageOwner)
			if stage == nil {
				return insertCacheCount("inserted", 0), nil
			}
			stmt = &Insert{Table: flush.Table, stagedRows: stage.Rows}
			notifyTables = nil
		}
		// A direct ResultStream pins only its source table, not contentMu for
		// the lifetime of a slow client. Detach a pinned target before WAL/DML
		// planning records table pointers so this statement mutates a private
		// copy while the stream retains its stable source.
		detachStreamSnapshotsForWrite(db, tenant, stmt)
	}

	// walBefore is the pre-image WALManager logging diffs against. It is taken
	// for every mutating statement, not just DML, so that CREATE/DROP/ALTER
	// TABLE are logged too — a schema change that never reaches the log is
	// replayed onto a database that no longer has the table.
	var walBefore *storage.DB
	if !readOnly && db.StatementWAL() != nil {
		walBefore = db.MetaSnapshot()
	}

	var plan *dmlPlan
	var singleInsert *singleInsertExecution
	if !readOnly {
		if insert, ok := stmt.(*Insert); ok && canPoolSingleInsertShape(insert) {
			// Check live trigger and foreign-key metadata before borrowing.
			var candidate dmlPlan
			newDMLPlan(ctx, &candidate, db, tenant, insert)
			if candidate.table != nil && !candidate.tenantFK && !candidate.hasTriggers() {
				singleInsert = singleInsertExecutionPool.Get().(*singleInsertExecution)
				plan = &singleInsert.plan
			} else {
				plan = new(dmlPlan)
			}
			*plan = candidate
		} else {
			var planStorage dmlPlan
			plan = newDMLPlan(ctx, &planStorage, db, tenant, stmt)
			// Cancellation during a key probe must not trigger the full
			// rollback snapshot used when no index is available.
			if _, update := stmt.(*Update); update {
				if err := checkCtx(ctx); err != nil {
					preparePhase.finish(0)
					recordAudit(ctx, db, tenant, auditStmt, err)
					return nil, err
				}
			}
		}
	}
	if insert, ok := stmt.(*Insert); ok && insert.batch != nil {
		rows := insert.batch.stage(plan, insert.Cols)
		if rows == nil {
			notifyTables = []storage.TableRef{}
			return nil, ErrBatchUnsupported
		}
		// The entire block is owned and in schema order. Reuse the staged
		// append path including its snapshot, invalidations and notifications.
		stmt = &Insert{Table: insert.Table, stagedRows: rows}
		plan.stmt = stmt
	}
	if flush != nil {
		target := planTable(plan)
		if target == nil {
			return nil, fmt.Errorf("cannot flush cached inserts: no target table %q", flush.Table)
		}
		if storage.ResidentTable(db, tenant, flush.Table) != target {
			// An evictable backend can return an untracked read lease after
			// rejecting admission. Sync would not see mutations to that lease.
			return nil, fmt.Errorf("cannot flush cached inserts: %q did not fit in the table cache", flush.Table)
		}
		if err := checkInsertStageSchema(target, stage); err != nil {
			return nil, err
		}
	}

	var appendOnlySnapshot storage.StatementSnapshot
	var snapshot *storage.StatementSnapshot
	switch {
	case needsStatementRollbackWithProc(stmt, procedure):
		var snapshotErr error
		if table, rowIDs, ok := rowUpdateSnapshotTarget(plan); ok {
			snapshot, snapshotErr = db.SnapshotForRowUpdateStatement(tenant, table, rowIDs)
		} else if table, rowIDs, ok := rowDeleteSnapshotTarget(plan); ok {
			snapshot, snapshotErr = db.SnapshotForRowDeleteStatement(tenant, table, rowIDs)
		} else if canSnapshotAppendOnly(plan) {
			db.CaptureInsertTableStatement(&appendOnlySnapshot, tenant, plan.table)
			snapshot = &appendOnlySnapshot
		} else if singleInsert != nil {
			// A plain INSERT used the append-only branch above. The
			// UPSERT may replace an existing row and needs to save it.
			upsertSnapshot := &singleInsert.snapshot
			db.CaptureInsertTableStatement(upsertSnapshot, tenant, plan.table)
			plan.singleUpsertSnapshot = upsertSnapshot
			snapshot = upsertSnapshot
		} else if table, ok := rowsOnlySnapshotTarget(plan); ok {
			snapshot, snapshotErr = db.SnapshotForRowsOnlyStatement(tenant, table)
		} else if table, ok := tableScopedSnapshotTarget(plan); ok {
			snapshot, snapshotErr = db.SnapshotForTableStatement(tenant, table)
		} else {
			snapshot = db.SnapshotForStatement()
		}
		if snapshotErr != nil {
			if preparePhase != nil {
				preparePhase.finish(0)
			}
			recordAudit(ctx, db, tenant, auditStmt, snapshotErr)
			return nil, snapshotErr
		}
	case walBefore != nil:
		// A statement that will be written to the WAL needs a rollback point
		// even when it is not DML: if the log append fails, the change must not
		// remain in memory, or this process would keep serving a table that
		// recovery will not reconstruct. DDL is rare enough that the full
		// snapshot is the right trade here.
		snapshot = db.SnapshotForStatement()
	}
	if snapshot != nil && db.HasChangeWatchers() {
		if refs, scoped := snapshot.RestoredTables(); scoped {
			notifyTables = refs
		}
	}
	if preparePhase != nil {
		preparePhase.finish(0)
	}
	// Runs after the rollback defer below (defers unwind last-in-first-out), so
	// the snapshot is only disarmed once it can no longer be needed. Without
	// it, a statement's armed catalog rollback point would still be installed
	// when the next statement mutated the catalog, and would capture that
	// statement's pre-image instead. See storage.ReleaseStatementSnapshot.
	statementWAL := newStatementWAL(db, singleInsert)
	defer func() {
		db.ReleaseStatementSnapshot(snapshot)
		if singleInsert != nil {
			// Clear the plan, rollback snapshot and WAL state before reuse.
			*singleInsert = singleInsertExecution{}
			singleInsertExecutionPool.Put(singleInsert)
		}
	}()
	defer func() { recordAudit(ctx, db, tenant, auditStmt, err) }()
	defer func() {
		if err == nil || snapshot == nil {
			return
		}
		db.RestoreStatementSnapshot(snapshot)
		purgeCachesAfterRollback(db, snapshot)
	}()
	defer func() {
		if err != nil {
			if abortErr := statementWAL.abort(db); abortErr != nil {
				err = errors.Join(err, fmt.Errorf("abort statement WAL: %w", abortErr))
			}
		}
	}()
	var runPhase, finalizePhase *queryPhase
	defer func() {
		if r := recover(); r != nil {
			runPhase.finish(0)
			finalizePhase.finish(0)
			err = fmt.Errorf("internal error executing statement: %v", r)
		}
	}()

	cache := newSubqueryResultCache()
	defer releaseSubqueryResultCache(cache)
	env := ExecEnv{ctx: ctx, tenant: tenant, db: db, statementWAL: statementWAL, now: time.Now(), subqueryCache: cache, dml: plan, procedureOverride: procedure, rollbackArmed: snapshot != nil}
	if selectStmt, ok := stmt.(*Select); ok && selectStmt.From.TableFunc != nil && profile == nil && !db.IsShadow() && !db.IsRBACEnabled() {
		env.vectorReadRoot = selectStmt
		env.vectorReadGuard = guard
	}
	if profile != nil {
		runPhase = profile.start(rootID, "RUN", profile.nodes[rootID-1].detail)
		if _, isSelect := stmt.(*Select); isSelect {
			// A Go procedure can launch concurrent child statements. Only
			// SELECT propagates the synchronous collector to nested work.
			env.profile, env.profileParent = profile, runPhase.index+1
		}
	}
	env.driverPage = output.page
	if output.cursor != nil && db.IsReadOnly() && !db.IsShadow() && db.AuditLog() == nil && !db.IsRBACEnabled() {
		env.sequenceCursor = output.cursor
	}
	var columnarHandled bool
	if columns != nil {
		selectStmt := stmt.(*Select)
		columnarHandled, err = executeSimpleColumnarSelect(env, selectStmt, columns)
		if !columnarHandled && err == nil {
			rs, columnarHandled, err = executeSimpleColumnarAggregate(env, selectStmt, columns)
		}
	}
	if !columnarHandled && err == nil {
		rs, err = execStmtWithColumns(env, stmt, columns)
	}
	if err == nil && columns != nil && rs != nil && transposeFallback {
		*columns = columnarFromRows(rs)
	}
	if runPhase != nil {
		runPhase.finish(profileResultRows(rs))
	}
	if profile != nil && err == nil && !readOnly {
		finalizePhase = profile.start(rootID, "FINALIZE", "commit, WAL and durability")
	}
	if err == nil {
		err = statementWAL.commit()
	}
	if err == nil {
		err = maybeLogToWALManager(db, walBefore)
	}
	if err == nil && flush != nil {
		db.DiscardStagedInserts(tenant, flush.Table, stageOwner)
		rs = insertCacheCount("inserted", len(stage.Rows))
	}
	// The driver opens an ambient AdvancedWAL transaction before every write in
	// an explicit SQL transaction. That makes statementWAL.started true even
	// for pure DDL, despite no row record having been written. Classify the
	// statement itself here rather than inferring it from that transaction
	// state, otherwise CREATE TABLE inside BEGIN...COMMIT never asks the live
	// database for its post-commit durability checkpoint.
	if err == nil && !isReadOnlyStatementWithProc(stmt, procedure) && !isAtomicDML(stmt) {
		// AdvancedWAL has row-level records for DML, but pure DDL/catalog
		// statements have no row operation to grow its normal checkpoint
		// counters. On a live DB, write the snapshot synchronously while this
		// statement still owns contentMu, so "statement succeeded" has no
		// crash window before CREATE/DROP/ALTER, views, triggers, jobs or RBAC
		// metadata becomes durable. A transaction shadow must never touch the
		// shared WAL checkpoint request: its uncommitted state is private, so it
		// records a shadow-local fact for the driver to publish only after a
		// successful COMMIT instead. That distinction keeps a ROLLBACK from
		// needlessly invalidating otherwise healthy replica feed positions.
		if wal := db.StatementAdvancedWAL(); wal != nil {
			if db.IsShadow() {
				db.MarkAdvancedWALMetadataDirty()
			} else {
				// Mark this as metadata work before the synchronous checkpoint.
				// The checkpoint stores its marker as the replication boundary,
				// because no row-level WAL record can teach an existing replica
				// about this DDL/catalog mutation.
				wal.RequestCheckpoint()
				if checkpointErr := wal.CheckpointWhileContentLocked(db); checkpointErr != nil {
					if errors.Is(checkpointErr, storage.ErrAdvancedWALCheckpointActiveTransactions) {
						// An embedding application may use an ambient transaction on
						// the live DB directly. Do not snapshot its uncommitted state;
						// its terminal event will wake the scheduler instead.
						wal.RequestCheckpoint()
					} else {
						err = checkpointErr
					}
				}
			}
		}
	}
	if finalizePhase != nil {
		finalizePhase.finish(0)
	}
	return rs, err
}

// purgeCachesAfterRollback drops the derived state that a rolled-back
// statement may have built from rows that are no longer there: the
// constraint-value index and retrieval/geo/routing caches. A restore may keep
// the same table pointer and reuse a version for different data, so pointer
// and version checks alone cannot detect every rolled-back cache entry.
//
// It is scoped to the tables the snapshot actually restored. A statement whose
// rollback point covers one table is, by construction, a statement that no
// trigger and no foreign-key action could have taken outside that table — the
// snapshot selectors above only choose those shapes under exactly that
// condition. Purging everything instead meant one rejected INSERT threw away
// every other table's warm caches, for every caller in the process.
func purgeCachesAfterRollback(db *storage.DB, snapshot *storage.StatementSnapshot) {
	refs, scoped := snapshot.RestoredTables()
	if !scoped {
		for _, rollbackTenant := range db.ListTenants() {
			for _, table := range db.ListTables(rollbackTenant) {
				invalidateConstraintIndexes(table)
				purgeVectorCachesFor(rollbackTenant, table.Name)
				purgeFTSCachesFor(rollbackTenant, table.Name)
				purgeGeoGridCachesFor(rollbackTenant, table.Name)
				purgeRouteGraphCachesFor(rollbackTenant, table.Name)
				purgeVecQueryCacheFor(rollbackTenant, table.Name)
				purgeRAGContextCachesFor(rollbackTenant, table.Name)
				purgeRAGPreFilterCachesFor(table.Name)
			}
		}
		return
	}
	for _, ref := range refs {
		if table, err := db.Get(ref.Tenant, ref.Table); err == nil {
			invalidateConstraintIndexes(table)
		}
		purgeVectorCachesFor(ref.Tenant, ref.Table)
		purgeFTSCachesFor(ref.Tenant, ref.Table)
		purgeGeoGridCachesFor(ref.Tenant, ref.Table)
		purgeRouteGraphCachesFor(ref.Tenant, ref.Table)
		purgeVecQueryCacheFor(ref.Tenant, ref.Table)
		purgeRAGContextCachesFor(ref.Tenant, ref.Table)
		purgeRAGPreFilterCachesFor(ref.Table)
	}
}

// dmlPlan is the planning work executeStatement has to do anyway, in order to
// choose the cheapest rollback snapshot for a mutating statement, kept so the
// DML handler that runs immediately afterwards reuses it instead of computing
// the same values a second time. Before it existed, a point UPDATE built its
// column index and ran its constraint-index seek twice per statement — once
// while picking a snapshot shape, once in buildSimpleUpdatePlan — which
// measured at roughly 30% of the statement's total cost.
//
// Reuse is sound because nothing between those two points can invalidate it:
// executeStatement holds the content write lock across both, and everything it
// does in between (the WAL metadata pre-image, taking the rollback snapshot,
// binding the statement WAL) only reads.
//
// Every field is an optimization with no semantics of its own. A consumer that
// finds no plan — nested DML dispatched through execStmt, a handler called
// directly by a test, or a field this statement shape does not precompute —
// computes the value itself exactly as before.
type dmlPlan struct {
	// stmt is the identity guard: see ExecEnv.planFor.
	stmt Statement
	// table is the statement's target table, or nil when it does not resolve.
	// The handler reports that lookup error itself, with its own wording.
	table         *storage.Table
	before, after []*storage.CatalogTrigger
	// colIndex and rowIDs are populated only for the statement shapes whose
	// handler is going to need them again; a nil colIndex means "not
	// precomputed". rowIDsFound mirrors the seek's own found result, which is
	// distinct from an empty candidate set (an indexed negative lookup).
	colIndex map[string]int
	rowIDs   []int
	// updateSets resolves and sorts UPDATE assignments once. The same compact
	// list feeds snapshot selection, the simple fast path and the general path.
	updateSets       []simpleUpdateSet
	updateIndexNames []string
	// A triggerless single-row UPSERT can append or replace one row. The
	// conflict handler records the old row once it knows which was chosen.
	singleUpsertSnapshot *storage.StatementSnapshot

	// Checking tenantFK can load schemas from a persistent backend.
	// tenantFKKnown is false when the statement shape never asks for it.
	tenantFK             bool
	tenantFKKnown        bool
	upsertUpdateTriggers bool
	rowIDsFound          bool
	updateSetsKnown      bool
}

func (p *dmlPlan) hasTriggers() bool {
	return len(p.before) > 0 || len(p.after) > 0 || p.upsertUpdateTriggers
}

// planTable returns the target table a plan already resolved, or nil when
// there is no plan or the lookup failed. A nil result means the caller must
// call db.Get itself — which is also how the lookup error reaches the caller
// with the wording it has always had.
func planTable(plan *dmlPlan) *storage.Table {
	if plan == nil {
		return nil
	}
	return plan.table
}

// planTriggers returns the statement's trigger lists, falling back to a
// catalog lookup when nothing was precomputed.
func planTriggers(plan *dmlPlan, env ExecEnv, table string, event storage.TriggerEvent) (before, after []*storage.CatalogTrigger) {
	if plan != nil {
		return plan.before, plan.after
	}
	return env.db.Catalog().GetTriggersForEvent(table, event)
}

// planColumnIndex returns the precomputed lower-cased column index for the
// statement's target table, or nil when the plan did not build one.
func planColumnIndex(plan *dmlPlan) map[string]int {
	if plan == nil {
		return nil
	}
	return plan.colIndex
}

// planConstraintRows returns the precomputed index candidate set
// and whether the seek found an index to use, falling back to seek() when the
// plan holds no precomputed answer. A non-nil colIndex is what marks the pair
// as precomputed: newDMLPlan only ever fills them in together.
func planConstraintRows(plan *dmlPlan, seek func() ([]int, bool)) ([]int, bool) {
	if plan != nil && plan.colIndex != nil {
		return plan.rowIDs, plan.rowIDsFound
	}
	return seek()
}

// planTenantHasForeignKeys reuses the tenant schema check already done for stmt
// while choosing the rollback snapshot.
func planTenantHasForeignKeys(env ExecEnv, stmt Statement) bool {
	if plan := env.planFor(stmt); plan != nil && plan.tenantFKKnown {
		return plan.tenantFK
	}
	return env.db.TenantHasForeignKeys(env.tenant)
}

// newDMLPlan precomputes the shared facts about a mutating statement into out,
// returning it. It returns nil for anything that is not INSERT/UPDATE/DELETE,
// which is also what every consumer treats as "compute it yourself".
//
// The caller supplies the storage so an ordinary statement does not pay a heap
// allocation for the plan itself.
func newDMLPlan(ctx context.Context, out *dmlPlan, db *storage.DB, tenant string, stmt Statement) *dmlPlan {
	var name string
	var event storage.TriggerEvent
	switch s := stmt.(type) {
	case *Insert:
		name, event = s.Table, storage.TriggerInsert
	case *Update:
		name, event = s.Table, storage.TriggerUpdate
	case *Delete:
		name, event = s.Table, storage.TriggerDelete
	default:
		return nil
	}
	plan := out
	plan.stmt = stmt
	plan.before, plan.after = db.Catalog().GetTriggersForEvent(name, event)
	// A plain INSERT only checks outgoing references. Its DO UPDATE branch
	// can also cascade into child tables or fire UPDATE triggers, both of
	// which need a rollback point covering more than the insert target.
	insert, isInsert := stmt.(*Insert)
	upsert := isInsert && insert.OnConflict.canUpdate()
	if upsert {
		before, after := db.Catalog().GetTriggersForEvent(name, storage.TriggerUpdate)
		plan.upsertUpdateTriggers = len(before) > 0 || len(after) > 0
	}
	// A trigger may create a referencing table between upserted rows. The
	// full snapshot already covers its side effects; resolve FKs at runtime.
	if !isInsert || (upsert && !plan.hasTriggers()) {
		plan.tenantFK = db.TenantHasForeignKeys(tenant)
		plan.tenantFKKnown = true
	}
	table, err := db.Get(tenant, name)
	if err != nil {
		return plan
	}
	plan.table = table
	if update, ok := stmt.(*Update); ok {
		if sets, setErr := resolveUpdateSets(table, update.Sets); setErr == nil {
			plan.updateSets = sets
			plan.updateSetsKnown = true
			plan.updateIndexNames = secondaryIndexNamesForUpdate(table, sets)
		}
	}
	if plan.hasTriggers() {
		// Every consumer of colIndex/rowIDs below is disabled by a trigger.
		return plan
	}
	switch s := stmt.(type) {
	case *Update:
		// Precomputed under exactly the conditions that make both
		// rowUpdateSnapshotTarget and executeSimpleUpdateFastPath want them:
		// a tenant with foreign keys disables both.
		if plan.tenantFK {
			return plan
		}
		plan.colIndex = simpleColumnIndex(table, s.Table)
		if s.Where != nil {
			plan.rowIDs, plan.rowIDsFound = selectUpdateRows(ctx, table, plan.colIndex, s.Where)
		}
	case *Delete:
		// Both consumers (rowDeleteSnapshotTarget and executeDelete's point
		// path) do nothing without a WHERE clause.
		if s.Where == nil {
			return plan
		}
		plan.colIndex = simpleColumnIndex(table, s.Table)
		plan.rowIDs, _, _, plan.rowIDsFound = selectDeleteConstraintRows(table, plan.colIndex, s.Where)
	}
	return plan
}

// canSnapshotAppendOnly identifies the narrow INSERT fast path whose
// failed execution can be rolled back by truncating appended rows and, when
// the table carries secondary indexes, removing exactly those rows' entries
// from each one (see restoreInsertTable). A table with any OTHER
// mutating side effect a plain row-truncate cannot undo — a trigger, most
// prominently, which can write to arbitrary other tables — still needs the
// full cloned-table snapshot; that is the only remaining disqualifier here.
//
// A secondary index used to disqualify a table from this path entirely,
// because rollback only truncated table.Rows and left the index pointing at
// rows about to disappear. That made every INSERT into an indexed table
// (idx_chunks_source_chunk-style corpora especially) pay a full
// cloneTable/cloneRows copy of the table's ENTIRE current row set on every
// single statement, independent of how many rows that statement actually
// inserted -- turning bulk ingestion into an indexed table quadratic in the
// table's final size. restoreInsertTable now undoes the index inserts
// too, so that cost is gone on the (overwhelmingly common) successful path;
// only an actual rollback pays a now much smaller O(rows this statement
// appended) price instead of the old O(table size) one.
func canSnapshotAppendOnly(plan *dmlPlan) bool {
	if plan == nil || plan.table == nil || plan.hasTriggers() {
		return false
	}
	s, ok := plan.stmt.(*Insert)
	return ok && !s.OnConflict.canUpdate()
}

func canPoolSingleInsertShape(s *Insert) bool {
	if s.Cached || s.Select != nil || s.stagedRows != nil || len(s.Rows) != 1 {
		return false
	}
	if s.OnConflict == nil {
		return !s.OnConflictDoNothing && len(s.Returning) == 0
	}
	// RETURNING runs after the write. Expressions that may evaluate a
	// subquery or rebuild a derived search index retain the general snapshot.
	return s.OnConflict.canUpdate() && directInsertProjections(s.Returning)
}

// rowUpdateSnapshotTarget identifies an UPDATE whose index candidate set
// bounds every row the statement can replace. The compact
// snapshot is safe when no trigger/FK can write elsewhere; storage restores
// secondary-index entries for those bounded rows as part of rollback.
func rowUpdateSnapshotTarget(plan *dmlPlan) (string, []int, bool) {
	if plan == nil {
		return "", nil, false
	}
	s, ok := plan.stmt.(*Update)
	if !ok || plan.tenantFK || plan.hasTriggers() {
		return "", nil, false
	}
	if plan.table == nil {
		return "", nil, false
	}
	if !plan.rowIDsFound {
		return "", nil, false
	}
	return s.Table, plan.rowIDs, true
}

// rowDeleteSnapshotTarget identifies a single-row DELETE whose rollback can
// reinsert one saved row instead of cloning the full table.
func rowDeleteSnapshotTarget(plan *dmlPlan) (string, []int, bool) {
	if plan == nil {
		return "", nil, false
	}
	s, ok := plan.stmt.(*Delete)
	if !ok || plan.tenantFK || plan.hasTriggers() {
		return "", nil, false
	}
	if plan.table == nil || !plan.rowIDsFound || len(plan.rowIDs) > 1 {
		return "", nil, false
	}
	if len(plan.table.Indexes) > 0 {
		// An equality seek with no RETURNING removes one row by swapping it
		// with the last row. Keep the general snapshot for indexed scans and
		// residual predicates, which can evaluate other expressions.
		predicate, ok := s.Where.(*Binary)
		if !ok || predicate.Op != "=" || len(s.Returning) != 0 {
			return "", nil, false
		}
	}
	return s.Table, plan.rowIDs, true
}

// rowsOnlySnapshotTarget identifies the UPDATE and DELETE statements that
// tableScopedSnapshotTarget would give a deep table clone, and for which a copy of
// the row headers is enough (see storage.SnapshotForRowsOnlyStatement): the same
// conditions, restricted to the two statements that replace rows instead of
// appending them. INSERT has its own, cheaper snapshot above.
func rowsOnlySnapshotTarget(plan *dmlPlan) (string, bool) {
	if plan == nil || plan.hasTriggers() || plan.tenantFK {
		return "", false
	}
	switch s := plan.stmt.(type) {
	case *Update:
		return s.Table, true
	case *Delete:
		return s.Table, true
	}
	return "", false
}

// tableScopedSnapshotTarget identifies DML that cannot mutate a table other
// than its target. In that common case a table-scoped rollback point avoids
// cloning every table on each statement. Triggers and FK cascades can write
// elsewhere, so they deliberately retain the full-database snapshot.
func tableScopedSnapshotTarget(plan *dmlPlan) (string, bool) {
	if plan == nil || plan.hasTriggers() || plan.tenantFK {
		return "", false
	}
	switch s := plan.stmt.(type) {
	case *Insert:
		return s.Table, true
	case *Update:
		return s.Table, true
	case *Delete:
		return s.Table, true
	default:
		return "", false
	}
}

func isAtomicDML(stmt Statement) bool {
	switch s := stmt.(type) {
	case *Insert, *Update, *Delete:
		return true
	case *Explain:
		// EXPLAIN ANALYZE executes its inner statement in the outer statement
		// lifecycle, so it needs the same rollback guarantee as direct DML.
		return s.Analyze && isAtomicDML(s.Statement)
	default:
		return false
	}
}

// needsStatementRollback includes ordinary atomic DML plus option-declared
// stored procedures. It stays separate from isAtomicDML because the latter is
// also used to decide AdvancedWAL metadata checkpointing: an atomic procedure
// may execute DDL as well as row changes and must not be mistaken for pure DML.
func needsStatementRollback(stmt Statement) bool {
	return needsStatementRollbackWithProc(stmt, nil)
}

// needsStatementRollbackWithProc is needsStatementRollback, but for a
// *CallProcedure it uses resolved (when non-nil) instead of its own
// lookupStoredProcedure call. See isReadOnlyStatementWithProc for why: one
// resolution per statement, shared by every classification decision.
func needsStatementRollbackWithProc(stmt Statement, resolved *storedProcedure) bool {
	if isAtomicDML(stmt) {
		return true
	}
	switch s := stmt.(type) {
	case *CallProcedure:
		if resolved != nil {
			return resolved.options.Atomic
		}
		procedure, ok := lookupStoredProcedure(s.Name)
		return ok && procedure.options.Atomic
	case *Explain:
		return s.Analyze && needsStatementRollbackWithProc(s.Statement, resolved)
	default:
		return false
	}
}

// recordAudit appends one entry to db's audit log, if one is attached.
func recordAudit(ctx context.Context, db *storage.DB, tenant string, stmt Statement, err error) {
	log := db.AuditLog()
	if log == nil {
		return
	}
	text, ok := auditTextFromContext(ctx)
	if !ok {
		text = fmt.Sprintf("<%T>", stmt)
	}
	user, _ := UserFromContext(ctx)
	errMsg := ""
	if err != nil {
		errMsg = err.Error()
	}
	log.Append(tenant, user, text, err == nil, errMsg)
}
