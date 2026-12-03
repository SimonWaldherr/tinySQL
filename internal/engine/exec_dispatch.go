package engine

import (
	"fmt"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// execStmt dispatches a statement while the caller already holds the content
// lock. Nested execution must use this function rather than Execute because
// sync.RWMutex is not reentrant.
func execStmt(env ExecEnv, stmt Statement) (*ResultSet, error) {
	return execStmtWithColumns(env, stmt, nil)
}

func execStmtWithColumns(env ExecEnv, stmt Statement, columns *ColumnarResultSet) (*ResultSet, error) {
	if isCachedInsertCommand(stmt) {
		return nil, fmt.Errorf("cached insert commands require a top-level statement")
	}
	if env.db.IsReadOnly() {
		if err := rejectIfMutating(stmt); err != nil {
			return nil, err
		}
	}
	if !isReadOnlyStatementWithProc(stmt, env.procedureOverride) {
		// Nested trigger/procedure statements reuse their caller's content
		// write lock and therefore bypass executeStatement. Keep their table
		// mutations on the copy-on-write side of any active stream snapshot.
		detachStreamSnapshotsForWrite(env.db, env.tenant, stmt)
	}
	switch s := stmt.(type) {
	case *Explain:
		return executeExplain(env, s)
	case *Analyze:
		return executeAnalyze(env, s)
	case *Pragma:
		return executePragma(env, s)
	case *CreateTable:
		return executeCreateTable(env, s)
	case *DropTable:
		return executeDropTable(env, s)
	case *CreateIndex:
		return executeCreateIndex(env, s)
	case *DropIndex:
		return executeDropIndex(env, s)
	case *CreateView:
		return executeCreateView(env, s)
	case *DropView:
		return executeDropView(env, s)
	case *CreateMaterializedView:
		return executeCreateMaterializedView(env, s)
	case *DropMaterializedView:
		return executeDropMaterializedView(env, s)
	case *RefreshMaterializedView:
		return executeRefreshMaterializedView(env, s)
	case *AlterViewMaterialize:
		return executeAlterViewMaterialize(env, s)
	case *AlterMaterializedViewToView:
		return executeAlterMaterializedViewToView(env, s)
	case *AlterTable:
		return executeAlterTable(env, s)
	case *Insert:
		return executeInsert(env, s)
	case *Update:
		return executeUpdate(env, s)
	case *Delete:
		return executeDelete(env, s)
	case *CallProcedure:
		return executeCallProcedure(env, s)
	case *Select:
		return executeSelectWithColumns(env, s, columns)
	case *CreateJob:
		return executeCreateJob(env, s)
	case *AlterJob:
		return executeAlterJob(env, s)
	case *DropJob:
		return executeDropJob(env, s)
	case *CreateTrigger:
		return executeCreateTrigger(env, s)
	case *DropTrigger:
		return executeDropTrigger(env, s)
	case *CreateUser:
		return executeCreateUser(env, s)
	case *DropUser:
		return executeDropUser(env, s)
	case *AlterUser:
		return executeAlterUser(env, s)
	case *CreateRole:
		return executeCreateRole(env, s)
	case *DropRole:
		return executeDropRole(env, s)
	case *GrantPrivilege:
		return executeGrantPrivilege(env, s)
	case *RevokePrivilege:
		return executeRevokePrivilege(env, s)
	case *GrantRoleStmt:
		return executeGrantRoleStmt(env, s)
	case *RevokeRoleStmt:
		return executeRevokeRoleStmt(env, s)
	}
	return nil, fmt.Errorf("unknown statement")
}

func isReadOnlyStatement(stmt Statement) bool {
	return isReadOnlyStatementWithProc(stmt, nil)
}

// isReadOnlyStatementWithProc is isReadOnlyStatement, but for a *CallProcedure
// it uses resolved (when non-nil) instead of its own lookupStoredProcedure
// call. executeStatement resolves the procedure once, up front, and passes
// that single snapshot down so this decision, the rollback decision (see
// needsStatementRollbackWithProc), and the actual dispatch in
// executeCallProcedure all agree even if another goroutine calls
// RegisterStoredProcedureWithOptions on the same name mid-statement.
func isReadOnlyStatementWithProc(stmt Statement, resolved *storedProcedure) bool {
	switch s := stmt.(type) {
	case *Select, *Pragma:
		return true
	case *CallProcedure:
		if resolved != nil {
			return resolved.options.ReadOnly
		}
		procedure, ok := lookupStoredProcedure(s.Name)
		return ok && procedure.options.ReadOnly
	case *Explain:
		// Plain EXPLAIN only inspects the statement. EXPLAIN ANALYZE executes
		// it, so it must use the inner statement's lock classification.
		return !s.Analyze || isReadOnlyStatementWithProc(s.Statement, resolved)
	default:
		return false
	}
}

// IsReadOnlyStatement reports the engine's current lock classification. CALL
// statements use their registered StoredProcedureOptions; unknown procedures
// remain conservatively mutating until execution reports the lookup error.
func IsReadOnlyStatement(stmt Statement) bool {
	return isReadOnlyStatement(stmt)
}

func rejectIfMutating(stmt Statement) error {
	if isReadOnlyStatement(stmt) {
		return nil
	}
	return fmt.Errorf("database is in read-only mode: %T statements are not allowed", stmt)
}

func executeAnalyze(env ExecEnv, s *Analyze) (*ResultSet, error) {
	tables := make([]*storage.Table, 0)
	if s.Table != "" {
		table, err := env.db.Get(env.tenant, s.Table)
		if err != nil {
			return nil, err
		}
		tables = append(tables, table)
	} else {
		tables = env.db.ListTables(env.tenant)
	}
	rows := make([]Row, 0, len(tables))
	for _, table := range tables {
		if err := checkCtx(env.ctx); err != nil {
			return nil, err
		}
		rowCount, columnCount, analyzedAt := table.AnalyzeSummary()
		row := Row{}
		putVal(row, "table_name", table.Name)
		putVal(row, "row_count", rowCount)
		putVal(row, "column_count", columnCount)
		putVal(row, "analyzed_at", analyzedAt)
		rows = append(rows, row)
	}
	return &ResultSet{Cols: []string{"table_name", "row_count", "column_count", "analyzed_at"}, Rows: rows}, nil
}
