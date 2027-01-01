// Transactions. A transaction runs against a private shadow database and is
// merged into the live one at COMMIT: table changes through ApplyWALChanges, the
// catalog separately, both guarded by conflict detection against the state the
// transaction started from.
package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func (c *conn) commitTx(ctx context.Context) error {
	// Check before txDirty: even the first write in a transaction may have
	// logged a row before failing. Both SQL COMMIT and sql.Tx.Commit end here.
	if c.shadow.AmbientWALRollbackOnly() {
		return errors.Join(storage.ErrAmbientWALRollbackOnly, c.rollbackTx())
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.inTx {
		return fmt.Errorf("tinysql: no active transaction")
	}
	// Read-only transactions produce no changes to merge: their snapshot is
	// either the immutable shared database (shadow == nil) or a private read
	// clone (shadow != nil, txBase == nil). Either way there is nothing to
	// commit, so skip the writer lock and change-collection entirely.
	if c.txReadOnly {
		c.clearTxState()
		return nil
	}
	// A BEGIN/COMMIT pair with no successful write cannot change the shared
	// database, so it needs neither the writer slot nor change collection.
	if !c.txDirty {
		if err := c.shadow.AbortAmbientWALTx(); err != nil {
			c.clearTxState()
			return err
		}
		c.clearTxState()
		return nil
	}
	if c.shadow == nil {
		return fmt.Errorf("tinysql: no active transaction snapshot")
	}
	if err := c.srv.acquireWriter(ctx); err != nil {
		return err
	}
	defer c.srv.releaseWriter()
	// writeMu serializes this commit against every other writer for its
	// whole span, mutation and persist alike -- see server.writeMu's doc
	// comment. commitTxApply's server.mu.Lock() is narrower: held only
	// while actually applying the transaction to the live DB, so a
	// concurrent SELECT is blocked only for that in-memory step, not for
	// the checkpoint/persist I/O that follows -- safe specifically because
	// writeMu still excludes every other writer while that I/O runs.
	c.srv.writeMu.Lock()
	defer c.srv.writeMu.Unlock()
	// Cancellation while waiting must not publish the transaction.
	if err := ctx.Err(); err != nil {
		return err
	}
	oldDB := c.srv.db
	newDB := c.shadow
	wal, needCheckpoint, err := c.commitTxApply(ctx, oldDB, newDB)
	if err != nil {
		return err
	}
	if wal != nil && needCheckpoint {
		if err := wal.Checkpoint(oldDB); err != nil {
			return err
		}
	}
	// A shadow transaction can contain pure DDL/catalog work that AdvancedWAL
	// has no row operation to encode. The engine records that only on the
	// private shadow; publish the checkpoint request after commitTxApply has
	// made the shadow live, never when a later ROLLBACK discards it. This closes
	// the crash window where CREATE TABLE followed by an immediate process exit
	// could otherwise be lost despite a successful transaction commit.
	if advanced := oldDB.AdvancedWAL(); advanced != nil {
		if newDB.AdvancedWALMetadataDirty() {
			advanced.RequestCheckpoint()
		}
		if advanced.CheckpointRequested() {
			if err := advanced.Checkpoint(oldDB); err != nil {
				return err
			}
		}
	}
	// The transaction is applied in memory at this point, so clear its state
	// either way — but do not report a successful COMMIT if the durable write
	// failed. An application that got "commit ok" and then lost the rows on
	// restart has no way to detect that; an error it can retry or alert on.
	persistErr := c.srv.persist()
	c.clearTxState()
	return persistErr
}

// commitTxApply performs every step of a commit that must exclude readers
// -- conflict detection, the WAL append (whose ResetDirty side effect isn't
// independently guarded, and whose cost is proportional to this
// transaction's own change set rather than the whole database), and
// actually applying the transaction's changes to oldDB (the live database)
// -- under server.mu.Lock(). It reports the WAL manager and whether a
// checkpoint is owed so the caller can run that, and persist(), afterward
// with server.mu released: both are safe to run concurrently with readers
// once this function returns, since the mutation they'd otherwise race
// with is already complete. The caller must already hold server.writeMu so
// no other writer's mutation can interleave with the checkpoint/persist
// tail.
//
// This function also reads (detectTxConflicts's Table.Version comparison)
// and writes (ApplyWALChanges/AdoptCatalog) oldDB's live table content
// directly, bypassing engine.Execute entirely -- so unlike an ordinary
// statement, it does not get contentMu for free from executeStatement.
// oldDB.LockContentForWrite() below is what closes that gap: without it, a
// job scheduler's engine.Execute call on the same *storage.DB (reachable
// when an app shares one DB between a driver server and StartJobScheduler
// via SetDefaultDB) could mutate a table's Rows/Version concurrently with
// this function reading or overwriting them, since the scheduler never
// touches server.mu/writeMu at all. See BeginTx (conn.go) for the
// equivalent gap on the snapshot/clone side.
func (c *conn) commitTxApply(ctx context.Context, oldDB, newDB *storage.DB) (wal *storage.WALManager, needCheckpoint bool, err error) {
	c.srv.mu.Lock()
	defer c.srv.mu.Unlock()
	oldDB.LockContentForWrite()
	defer oldDB.UnlockContentForWrite()
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := oldDB.CheckOpenForWrite(); err != nil {
		return nil, false, err
	}
	// A live table may have been sealed since BEGIN. Never publish writes
	// validated against an older access policy.
	if oldDB.IsReadOnly() || !oldDB.SameAccessPolicy(newDB) {
		_ = c.shadow.AbortAmbientWALTx()
		c.clearTxState()
		return nil, false, fmt.Errorf("%w: database access rules changed", ErrTransactionConflict)
	}
	changes := c.txBase.Changes(newDB)
	// The transaction's catalog work — CREATE VIEW/TRIGGER/JOB, GRANT, and the
	// materialized-view staleness marks DML leaves behind — lives on the
	// shadow's private catalog copy and is not part of `changes`, which covers
	// tables only. It has to be published with the transaction rather than
	// silently dropped at COMMIT.
	//
	// The revision counter is only a gate: ordinary DML takes the catalog's
	// write lock even when it changes nothing there, so a bumped revision does
	// not by itself mean this transaction has catalog state to commit. Compare
	// the contents to find out.
	catalogChanged := false
	var shadowCatalog storage.CatalogSnapshot
	if newDB.Catalog().Revision() != c.txCatalogRev {
		shadowCatalog = newDB.SnapshotCatalog()
		catalogChanged = !shadowCatalog.Equal(c.txCatalog)
	}
	if err := c.detectTxConflicts(oldDB, changes); err != nil {
		_ = c.shadow.AbortAmbientWALTx()
		c.clearTxState()
		return nil, false, err
	}
	if catalogChanged && !oldDB.SnapshotCatalog().Equal(c.txCatalog) {
		// Another connection changed the catalog after this transaction began.
		// Installing this transaction's copy would discard that change, so
		// report a retryable conflict instead.
		_ = c.shadow.AbortAmbientWALTx()
		c.clearTxState()
		return nil, false, fmt.Errorf("%w on the system catalog", ErrTransactionConflict)
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	// From the first WAL write onward, finish publishing and persisting the
	// transaction even if the request is canceled, keeping the commit atomic.
	wal = oldDB.WAL()
	if wal != nil && len(changes) > 0 {
		needCheckpoint, err = wal.LogTransaction(changes)
		if err != nil {
			return nil, false, err
		}
	}
	if err := newDB.CommitAmbientWALTx(); err != nil {
		return nil, false, err
	}
	if err := oldDB.ApplyWALChanges(changes); err != nil {
		return nil, false, err
	}
	if catalogChanged {
		oldDB.AdoptCatalog(newDB.Catalog())
	}
	// The basic WAL carries table changes, not named catalog objects.
	// Keep CREATE INDEX metadata recoverable with the table it belongs to.
	return wal, needCheckpoint || catalogChanged, nil
}

func (c *conn) detectTxConflicts(current *storage.DB, changes []storage.WALChange) error {
	if c.txBase == nil {
		return nil
	}
	for _, ch := range changes {
		currentTable, currentErr := current.Get(ch.Tenant, ch.Name)
		if currentErr != nil {
			currentTable = nil
		}
		if !c.txBase.Matches(ch.Tenant, ch.Name, currentTable) {
			return fmt.Errorf("%w on table %q", ErrTransactionConflict, ch.Name)
		}
	}
	return nil
}

func (c *conn) rollbackTx() error {
	if !c.inTx {
		return fmt.Errorf("tinysql: no active transaction")
	}
	// Discarding the shadow is enough for the in-memory state, but ModeAdvancedWAL
	// has already written this block's row operations to disk. Record the abort so
	// recovery discards them instead of replaying rolled-back rows.
	err := c.shadow.AbortAmbientWALTx()
	c.clearTxState()
	return err
}

type txSavepoint struct {
	name   string
	shadow *storage.DB // nil until the current shadow is about to diverge
	dirty  bool
}

func (c *conn) clearTxState() {
	if c.txRelease != nil {
		c.txRelease()
		c.txRelease = nil
	}
	c.inTx = false
	c.txBase = nil
	c.shadow = nil
	c.txReadOnly = false
	c.txDirty = false
	c.txCatalogRev = 0
	c.txCatalog = storage.CatalogSnapshot{}
	c.savepoints = nil
}

func (c *conn) savepoint(name string) error {
	if !c.inTx {
		return fmt.Errorf("tinysql: SAVEPOINT requires an active transaction")
	}
	c.savepoints = append(c.savepoints, txSavepoint{
		name:  strings.ToLower(name),
		dirty: c.txDirty,
	})
	return nil
}

func (c *conn) findSavepoint(name string) int {
	target := strings.ToLower(name)
	for i := len(c.savepoints) - 1; i >= 0; i-- {
		if c.savepoints[i].name == target {
			return i
		}
	}
	return -1
}

func (c *conn) rollbackToSavepoint(name string) error {
	if !c.inTx {
		return fmt.Errorf("tinysql: ROLLBACK TO SAVEPOINT requires an active transaction")
	}
	if c.shadow.AmbientWALRollbackOnly() {
		return storage.ErrAmbientWALRollbackOnly
	}
	idx := c.findSavepoint(name)
	if idx < 0 {
		return fmt.Errorf("tinysql: no such savepoint: %s", name)
	}
	sp := c.savepoints[idx]
	if sp.shadow != nil {
		if err := c.logSavepointRestore(sp.shadow); err != nil {
			return err
		}
		// Use the saved copy as the writable shadow. Savepoints at this same
		// state can share a fresh copy when execution resumes.
		sp.shadow.AdoptAmbientWALTx(c.shadow)
		c.shadow = sp.shadow
		for i := idx; i >= 0 && c.savepoints[i].shadow == sp.shadow; i-- {
			c.savepoints[i].shadow = nil
		}
	}
	c.txDirty = sp.dirty
	clear(c.savepoints[idx+1:])
	c.savepoints = c.savepoints[:idx+1]
	return nil
}

// freezeSavepoints records the state shared by consecutive savepoints before
// the next statement runs. Reads can also change the shadow, for example by
// refreshing a materialized view.
func (c *conn) freezeSavepoints() {
	start := len(c.savepoints)
	if start == 0 || c.savepoints[start-1].shadow != nil || c.shadow == nil {
		return
	}
	for start > 0 && c.savepoints[start-1].shadow == nil {
		start--
	}
	// The shadow can still share tables with the live database. Use the
	// same content read lock as BeginTx when copying them.
	c.shadow.LockContentForRead()
	defer c.shadow.UnlockContentForRead()
	c.srv.db.LockContentForRead()
	saved := c.shadow.SnapshotForWriteTx()
	c.srv.db.UnlockContentForRead()
	for i := start; i < len(c.savepoints); i++ {
		c.savepoints[i].shadow = saved
	}
}

// logSavepointRestore records, in the transaction's AdvancedWAL transaction,
// the row operations that discard what was done after saved was taken. A
// schema error is returned before anything is logged, so the transaction stays
// usable. Any other failure can leave part of the compensation in the log, so
// the whole transaction is rolled back rather than committed in that state.
func (c *conn) logSavepointRestore(saved *storage.DB) error {
	c.srv.db.LockContentForRead()
	err := c.shadow.LogSavepointRestore(saved)
	c.srv.db.UnlockContentForRead()
	if err == nil || errors.Is(err, storage.ErrSavepointSchemaRollback) {
		return err
	}
	if rbErr := c.rollbackTx(); rbErr != nil {
		return fmt.Errorf("tinysql: ROLLBACK TO SAVEPOINT failed (%v) and aborting the transaction also failed: %w", err, rbErr)
	}
	return fmt.Errorf("tinysql: ROLLBACK TO SAVEPOINT failed, the transaction was rolled back: %w", err)
}

func (c *conn) releaseSavepoint(name string) error {
	if !c.inTx {
		return fmt.Errorf("tinysql: RELEASE SAVEPOINT requires an active transaction")
	}
	idx := c.findSavepoint(name)
	if idx < 0 {
		return fmt.Errorf("tinysql: no such savepoint: %s", name)
	}
	clear(c.savepoints[idx:])
	c.savepoints = c.savepoints[:idx]
	return nil
}
