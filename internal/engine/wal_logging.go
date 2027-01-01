// Automatic WAL logging for INSERT/UPDATE/DELETE, for both WAL
// implementations tinySQL supports.
//
// tinySQL has two WAL implementations — the basic WALManager (whole-table
// snapshot diffing, used by ModeWAL) and AdvancedWAL (row-level, LSN-based,
// with real REDO/recovery, used by ModeAdvancedWAL) — but historically
// nothing in the engine's own INSERT/UPDATE/DELETE path called either one.
// Both were only driven by internal/driver's explicit BeginTx/Commit and
// autocommit paths. A caller using ModeWAL or ModeAdvancedWAL and writing
// through the ordinary tinysql.Execute API (not through internal/driver's
// connection machinery — e.g. cmd/server, or any direct embedder) got no
// durability logging at all: a silent gap, since nothing errored or warned
// about it, and DB.HealthCheck() still reported WALActive/AdvancedWALActive
// as true.
//
// Implicit AdvancedWAL transactions start with the first row change.
// Basic WAL transactions record changes to table versions instead.
package engine

import (
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// walAuto tracks the AdvancedWAL transaction (if any) for one
// INSERT/UPDATE/DELETE statement. Its zero value is inert: every method is a
// no-op when wal is nil, so callers can construct one unconditionally and
// only pay for the nil check.
type walAuto struct {
	wal            *storage.AdvancedWAL
	txID           storage.TxID
	table          string
	deferredCommit bool
}

// statementWAL groups the row records emitted by one outer Execute call into
// a single AdvancedWAL transaction. Nested DML from triggers shares this
// object, so its records cannot be committed if a later trigger fails and the
// statement is rolled back.
type statementWAL struct {
	wal     *storage.AdvancedWAL
	txID    storage.TxID
	started bool
	// ambient is set when txID belongs to a transaction the SQL driver owns.
	// Such a transaction must not be committed per statement.
	ambient      bool
	rowAttempted bool
}

// noWALStatement is the shared, immutable return value of newStatementWAL
// for the (common) case where no AdvancedWAL is attached. Every method on
// *statementWAL checks s.wal == nil and returns before touching any other
// field, so this zero-value instance is never mutated and is safe to hand
// out to any number of concurrent statements instead of heap-allocating a
// fresh, identical one per statement.
var noWALStatement = &statementWAL{}

// newStatementWAL binds a statement to the AdvancedWAL, if one is attached.
//
// When db has an ambient transaction — the SQL driver opened one for a
// BEGIN…COMMIT block — the statement joins it and never writes a commit
// record of its own: the driver commits or aborts the whole block, and
// recovery replays it only in the committed case. Otherwise the statement is
// its own implicitly-committed transaction, which is the correct autocommit
// behavior.
// Eligible single-row INSERTs keep the state with their pooled execution.
func newStatementWAL(db *storage.DB, insert *singleInsertExecution) *statementWAL {
	wal := db.StatementAdvancedWAL()
	if wal == nil {
		return noWALStatement
	}

	var state *statementWAL
	if insert != nil {
		state = &insert.wal
	} else {
		state = new(statementWAL)
	}
	txID, ambient := db.AmbientWALTx()
	*state = statementWAL{wal: wal, txID: txID, started: ambient, ambient: ambient}
	return state
}

func (s *statementWAL) begin() error {
	if s == nil || s.wal == nil || s.started {
		return nil
	}
	s.txID = s.wal.NewAutoTxID()
	if _, err := s.wal.LogBegin(s.txID); err != nil {
		return err
	}
	s.started = true
	return nil
}

func (s *statementWAL) commit() error {
	if s == nil || s.wal == nil || !s.started || s.ambient {
		return nil
	}
	_, err := s.wal.LogCommit(s.txID)
	if err == nil {
		s.started = false
	}
	return err
}

func (s *statementWAL) abort(db *storage.DB) error {
	if s == nil || s.wal == nil || !s.started {
		return nil
	}
	if s.ambient {
		if s.rowAttempted {
			db.MarkAmbientWALRollbackOnly()
			return storage.ErrAmbientWALRollbackOnly
		}
		return nil
	}
	_, err := s.wal.LogAbort(s.txID)
	if err == nil {
		s.started = false
	}
	return err
}

// beginWALAuto returns a table-local handle to the statement's transaction.
// A standalone handler starts its own implicit transaction and calls commit
// after logging all rows. The zero handle is inert without an AdvancedWAL.
func beginWALAuto(env ExecEnv, table string) (walAuto, error) {
	if state := env.statementWAL; state != nil {
		if state.wal == nil {
			return walAuto{}, nil
		}
		return walAuto{
			wal:            state.wal,
			table:          table,
			deferredCommit: true,
		}, nil
	}
	wal := env.db.AdvancedWAL()
	if wal == nil {
		return walAuto{}, nil
	}
	txID := wal.NewAutoTxID()
	if _, err := wal.LogBegin(txID); err != nil {
		return walAuto{}, err
	}
	return walAuto{wal: wal, txID: txID, table: table}, nil
}

func (a *walAuto) active() bool {
	return a != nil && a.wal != nil
}

// startRow marks the attempt before writing. A WAL I/O error may leave bytes
// on disk even when logging did not return a successful LSN.
func (a *walAuto) startRow(env ExecEnv) (bool, error) {
	if !a.active() {
		return false, nil
	}
	if s := env.statementWAL; s != nil {
		// Defer BEGIN until there is a record to write. An empty implicit
		// transaction would otherwise force a durable COMMIT on a miss.
		if err := s.begin(); err != nil {
			return false, err
		}
		a.txID = s.txID
		if s.ambient {
			s.rowAttempted = true
		}
	}
	return true, nil
}

func (a *walAuto) logInsert(env ExecEnv, rowIdx int, row []any, cols []storage.Column) error {
	if active, err := a.startRow(env); !active {
		return err
	}
	_, err := a.wal.LogInsert(a.txID, env.tenant, a.table, int64(rowIdx), row, cols)
	return err
}

func (a *walAuto) logUpdate(env ExecEnv, rowIdx int, before, after []any, cols []storage.Column) error {
	if active, err := a.startRow(env); !active {
		return err
	}
	_, err := a.wal.LogUpdate(a.txID, env.tenant, a.table, int64(rowIdx), before, after, cols)
	return err
}

func (a *walAuto) logDelete(env ExecEnv, rowIdx int, before []any, cols []storage.Column) error {
	if active, err := a.startRow(env); !active {
		return err
	}
	_, err := a.wal.LogDelete(a.txID, env.tenant, a.table, int64(rowIdx), before, cols)
	return err
}

// commit finalizes a standalone handler's transaction. The outer statement
// finalizes its own transaction after all handlers have completed.
func (a *walAuto) commit() error {
	if !a.active() {
		return nil
	}
	if a.deferredCommit {
		return nil
	}
	_, err := a.wal.LogCommit(a.txID)
	return err
}

// The same scope check that bounds statement rollback also bounds the
// basic WAL diff. The content lock keeps the DML target stable. DDL,
// triggers and cascades still need the complete directory pre-image.
type basicWALSnapshot struct {
	wal     *storage.WALManager
	before  *storage.DB
	table   *storage.Table
	version int
}

func (s *basicWALSnapshot) capture(db *storage.DB, plan *dmlPlan) {
	s.wal = db.StatementWAL()
	if s.wal == nil {
		return // Includes transaction shadows. The driver logs at commit.
	}
	if _, scoped := tableScopedSnapshotTarget(plan); scoped && plan.table != nil {
		s.table, s.version = plan.table, plan.table.Version
		return
	}
	s.before = db.MetaSnapshot()
}

func (s *basicWALSnapshot) logChanges(db *storage.DB, tenant string, stmt Statement) error {
	var changes []storage.WALChange
	if s.table == nil {
		changes = storage.CollectWALChanges(s.before, db)
	} else if s.table.Version != s.version {
		changes = []storage.WALChange{{Tenant: strings.ToLower(tenant), Name: s.table.Name, Table: s.table}}
	}
	if len(changes) == 0 {
		return nil
	}
	needCheckpoint, err := s.wal.LogTransaction(changes)
	if err != nil {
		return err
	}
	// A table image contains the keys but not the index catalog entry.
	// Keep both together across a restart, even below the WAL size limit.
	switch stmt.(type) {
	case *CreateIndex, *DropIndex, *AlterTable, *DropTable:
		needCheckpoint = true
	}
	if needCheckpoint {
		return s.wal.Checkpoint(db)
	}
	return nil
}
