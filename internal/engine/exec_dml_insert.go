// INSERT, the column defaults it applies, and the per-row constraint checks
// every mutating statement shares. The constraint-index cache lives here too:
// it is the lookup structure that makes PRIMARY KEY and UNIQUE enforcement
// something other than a full scan per row.
package engine

import (
	"fmt"
	"maps"
	"math"
	"math/bits"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func executeInsert(env ExecEnv, s *Insert) (*ResultSet, error) {
	rows := insertRowSource{values: s.Rows, staged: s.stagedRows}
	if s.Select != nil {
		var err error
		rows, err = executeInsertSource(env, s.Select)
		if err != nil {
			return nil, err
		}
	}
	if rows.len() == 0 && s.Select == nil {
		return nil, fmt.Errorf("INSERT requires at least one VALUES clause")
	}
	t := planTable(env.planFor(s))
	if t == nil {
		var err error
		if t, err = env.db.Get(env.tenant, s.Table); err != nil {
			return nil, err
		}
	}
	if len(s.Cols) == 0 && !s.DefaultValues {
		return executeInsertAllColumns(env, s, t, &rows)
	}
	return executeInsertSpecificColumns(env, s, t, &rows)
}

func executeInsertSource(env ExecEnv, sel *Select) (insertRowSource, error) {
	// Finish reading before the first write, including self-inserts.
	source, err := materializeSelect(env, sel)
	if err != nil {
		return insertRowSource{}, err
	}
	return insertRowsFromSelect(source), nil
}

func directInsertProjections(projs []SelectItem) bool {
	for _, p := range projs {
		if _, column := p.Expr.(*VarRef); !column && !p.Star {
			return false
		}
	}
	return true
}

// insertRowSource borrows one selected row at a time through a reusable set
// of literal slots. INSERT consumes it synchronously before advancing; stored
// rows and RETURNING maps retain values, never the temporary expressions.
type insertRowSource struct {
	lastID      int64
	values      [][]Expr
	staged      [][]any
	selected    *materializedSelect
	expressions []Expr
	literals    []Literal
}

func insertRowsFromResultSet(rs *ResultSet) insertRowSource {
	return insertRowsFromSelect(materializedRows(rs))
}

func insertRowsFromSelect(source materializedSelect) insertRowSource {
	rows := insertRowSource{selected: &source}
	rows.prepareSlots(len(source.names))
	return rows
}

func (s *insertRowSource) prepareSlots(width int) {
	if s.len() == 0 {
		return
	}
	s.expressions = make([]Expr, width)
	s.literals = make([]Literal, width)
	for i := range s.expressions {
		s.expressions[i] = &s.literals[i]
	}
}

func (s *insertRowSource) len() int {
	if s.staged != nil {
		return len(s.staged)
	}
	if s.selected != nil {
		return s.selected.count
	}
	return len(s.values)
}

func (s *insertRowSource) at(i int) []Expr {
	if s.selected == nil {
		return s.values[i]
	}
	for j := range s.literals {
		s.literals[j].Val = s.selected.value(i, j)
	}
	return s.expressions
}

// VALUES literals, bound parameters and INSERT SELECT's reusable literal slots
// already hold their value. VALUES expressions have no current row and get
// any outer or trigger bindings through the evaluation environment.
func evalInsertValue(env *ExecEnv, expr Expr) (any, error) {
	if literal, ok := expr.(*Literal); ok {
		return literal.Val, nil
	}
	return evalExpr(*env, expr, nil)
}

// storedScalarLiteral recognizes immutable values whose type and affinity
// already match the stored representation.
func storedScalarLiteral(column *storage.Column, value any) bool {
	if column.StrictJSON || column.AutoIncrement {
		return false
	}
	native := column.Affinity == storage.AffinityDefault
	switch v := value.(type) {
	case int64:
		// Large integers are already canonical on 32-bit platforms.
		return int64(int(v)) != v && column.Type == storage.IntType && (native || column.Affinity == storage.AffinityInteger)
	case int:
		return column.Type == storage.IntType && (native || column.Affinity == storage.AffinityInteger)
	case string:
		return column.Type == storage.TextType && (native || column.Affinity == storage.AffinityText)
	case float64:
		return (column.Type == storage.FloatType || column.Type == storage.Float64Type) && (native || column.Affinity == storage.AffinityReal)
	case bool:
		return column.Type == storage.BoolType && native
	}
	return false
}

// Reuse immutable interface values for repeated coordinates and category
// codes beyond the runtime's small integer cache. Keep the table bounded
// and allocate it only when a matching literal reaches an INT column.
var commonInsertInts = sync.OnceValue(func() []any {
	values := make([]any, 4096-256)
	for i := range values {
		values[i] = i + 256
	}
	return values
})

func evalInsertColumnValue(env *ExecEnv, expr Expr, column *storage.Column, adoptBlob bool) (any, error) {
	var value any
	var err error
	ownsBlob := false
	if literal, ok := expr.(*Literal); ok {
		value = literal.Val
		if storedScalarLiteral(column, value) {
			if n, ok := value.(int); ok && n >= 256 && n < 4096 {
				return commonInsertInts()[n-256], nil
			}
			return value, nil
		}
		if literal.ownsBlob && adoptBlob && isNativeBlobColumn(*column) {
			// Each bound value may be transferred to only one stored cell.
			literal.ownsBlob = false
			ownsBlob = true
		}
	} else {
		value, err = evalExpr(*env, expr, nil)
		if err != nil {
			return nil, err
		}
	}
	if ownsBlob {
		value, err = coerceBlob(value, true)
	} else {
		value, err = coerceColumnValue(value, *column)
	}
	if err != nil {
		return nil, fmt.Errorf("column %q: %w", column.Name, err)
	}
	return value, nil
}

func executeInsertAllColumns(env ExecEnv, s *Insert, t *storage.Table, rows *insertRowSource) (*ResultSet, error) {
	rowCount := rows.len()
	expected := len(t.Cols)
	plan := env.planFor(s)
	compactUpsert := plan != nil && plan.singleUpsertSnapshot != nil
	beforeTriggers, afterTriggers := planTriggers(plan, env, s.Table, storage.TriggerInsert)
	hasBefore := len(beforeTriggers) > 0
	hasAfter := len(afterTriggers) > 0
	var beforeRunner, afterRunner *triggerListRunner
	if hasBefore {
		beforeRunner = &triggerListRunner{triggers: beforeTriggers}
	}
	if hasAfter {
		afterRunner = &triggerListRunner{triggers: afterTriggers}
	}
	var conflictStorage preparedOnConflict
	onConflictPrep, beforeUpdateRunner, afterUpdateRunner, err := prepareInsertOnConflict(env, s, t, &conflictStorage, compactUpsert)
	if err != nil {
		return nil, err
	}
	// buildTableRow allocates a map(2*len(cols)); resolve both timing lists
	// once before the row loop and skip that map entirely when neither triggers
	// nor RETURNING needs it.
	needsInsertRow := hasBefore || hasAfter || len(s.Returning) > 0
	adoptBlob := compactUpsert || (!needsInsertRow && onConflictPrep == nil && !s.OnConflictDoNothing && rowCount == 1)
	canUpdate := s.OnConflict.canUpdate()
	var direct []returningColumn
	var returningRows []Row
	if len(s.Returning) > 0 {
		if !hasBefore && !hasAfter && onConflictPrep == nil && env.triggerRow == nil {
			direct = bindReturningColumns(t, s.Returning)
		}
		returningRows = make([]Row, 0, rowCount)
	}
	var keys tableRowKeys
	if (needsInsertRow && direct == nil) || beforeUpdateRunner != nil || afterUpdateRunner != nil || (canUpdate && (!onConflictPrep.directExcluded || onConflictPrep.next != nil)) {
		keys = newTableRowKeys(t.Cols, strings.ToLower(s.Table)+".")
	}
	// Triggers and cascading conflict updates can change the FK target
	// between rows. See fkTargetCache.
	var fks *fkTargetCache
	if !hasBefore && !hasAfter && !canUpdate {
		fks = &fkTargetCache{}
	}
	// Batches reuse the list across rows. A compact UPSERT needs it only
	// when it appends a row or changes an index key.
	var indexNames []string
	if !compactUpsert {
		indexNames = rawIndexNames(t)
		sort.Strings(indexNames)
	}
	// Which columns can ever fail validateOneRowConstraint is a pure function
	// of the schema; computed once here instead of validateRowConstraintsWith
	// visiting every column of the table (constrained or not) on every row.
	var constrainedBuf [16]int
	constrainedCols := constrainedColumnIndicesInto(t.Cols, constrainedBuf[:0])
	wal, err := beginWALAuto(env, s.Table)
	if err != nil {
		return nil, err
	}
	// Batch trigger-only rows share a column index and shallow value snapshot.
	// Copy the interfaces before firing so NEW stays stable even if a Go
	// procedure replaces cells in the inserted row. RETURNING owns its maps.
	useRawTriggerBinding := rowCount > 1 && len(s.Returning) == 0
	var binding triggerRowBinding
	inserted := 0
	updated := 0
	// Reserve row headers once when every input row will be appended on
	// success. A trigger or ON CONFLICT can change how many rows are appended.
	copyStaged := needsInsertRow || len(t.CheckConstraints) != 0 || t.AutoIncrementIndex() >= 0
	if !hasBefore && !hasAfter && !s.OnConflictDoNothing && onConflictPrep == nil {
		if !needsInsertRow && !wal.active() && rows.staged == nil && t.AutoIncrementIndex() < 0 {
			if used, err := insertEmptyKeyedBatch(env, t, rows.values); used || err != nil {
				if err != nil {
					return nil, err
				}
				return rows.finishInsert(env, s, t, &wal, rowCount, 0, nil, nil)
			}
		}
		if rows.staged != nil && !copyStaged && len(constrainedCols) == 0 && len(indexNames) == 0 && !wal.active() {
			// Staging already owns the typed cells. With no per-row work,
			// an empty table can adopt the batch, and a populated table
			// only needs one append of its row headers.
			if err := checkCtx(env.ctx); err != nil {
				return nil, err
			}
			if len(t.Rows) == 0 {
				t.Rows = rows.staged[:rowCount:rowCount]
			} else {
				t.Rows = append(t.Rows, rows.staged...)
				if err := checkCtx(env.ctx); err != nil {
					return nil, err
				}
			}
			return rows.finishInsert(env, s, t, &wal, rowCount, 0, nil, nil)
		}
		if rows.staged != nil && !copyStaged && len(t.Rows) == 0 {
			// Append reuses the staged row headers as it publishes each
			// validated row. The rollback point restores the old empty slice
			// if validation or the WAL fails.
			t.Rows = rows.staged[:0:rowCount]
		} else if rowCount > 1 {
			t.Rows = slices.Grow(t.Rows, rowCount)
		}
	}
	arena := dmlRowArena{rowsPerBlock: min(rowCount, 64)}
	for ri := 0; ri < rowCount; ri++ {
		if err := checkCtx(env.ctx); err != nil {
			return nil, err
		}
		var row []any
		if rows.staged != nil {
			row = rows.staged[ri]
			if copyStaged {
				// A failed CHECK or trigger must leave staging retryable.
				row = arena.row(expected)
				for i, cell := range rows.staged[ri] {
					row[i] = storage.CloneRowCell(cell)
				}
			}
		} else {
			vals := rows.at(ri)
			if len(vals) != expected {
				return nil, fmt.Errorf("INSERT expects %d values", expected)
			}
			row = arena.row(expected)
			for i, e := range vals {
				cv, err := evalInsertColumnValue(&env, e, &t.Cols[i], adoptBlob)
				if err != nil {
					return nil, err
				}
				row[i] = cv
			}
		}
		if err := assignAutoIncrement(t, row); err != nil {
			return nil, err
		}
		if s.OnConflictDoNothing || onConflictPrep != nil {
			skip, err := validateInsertNonUniqueConstraints(env, t, row, constrainedCols, fks, s.Ignore)
			if err != nil {
				return nil, err
			}
			if skip || s.OnConflictDoNothing && insertConflictsUniqueConstraint(t, row) {
				continue
			}
		}
		if onConflictPrep != nil {
			action, conflictRowID, err := onConflictPrep.firstConflict(t, row, compactUpsert)
			if err != nil {
				return nil, err
			}
			if action != nil {
				if action.clause.DoNothing {
					continue
				}
				didUpdate, retRow, err := applyOnConflictUpdate(env, s, t, conflictRowID, row, action, keys, indexNames, &wal, fks, beforeUpdateRunner, afterUpdateRunner)
				if err != nil {
					return nil, err
				}
				if didUpdate {
					updated++
					if len(s.Returning) > 0 && retRow != nil {
						returningRows = append(returningRows, retRow)
					}
				}
				continue
			}
		}
		if err := validateInsertRow(&env, t, row, constrainedCols, fks); err != nil {
			return nil, err
		}
		if needsInsertRow && direct == nil {
			if useRawTriggerBinding {
				if binding.newCols == nil {
					binding.newCols = indexInsertTriggerColumns(keys)
					binding.newValues = make([]any, len(keys.key))
				}
				copy(binding.newValues, row)
			} else {
				binding.newRow = buildTableRow(keys, row)
			}
		}
		if hasBefore {
			if err := beforeRunner.fireWithBinding(env, binding); err != nil {
				return nil, err
			}
		}
		if compactUpsert {
			indexNames = rawIndexNames(t)
			sort.Strings(indexNames)
		}
		if err := rows.appendInsertRow(&env, t, row, indexNames, &wal); err != nil {
			return nil, err
		}
		if hasAfter {
			if err := afterRunner.fireWithBinding(env, binding); err != nil {
				return nil, err
			}
		}
		if direct != nil {
			returningRows = append(returningRows, projectReturningColumns(direct, row))
		} else if len(s.Returning) > 0 {
			returningRows = append(returningRows, binding.newRow)
		}
		inserted++
	}
	return rows.finishInsert(env, s, t, &wal, inserted, updated, returningRows, direct)
}

func executeInsertSpecificColumns(env ExecEnv, s *Insert, t *storage.Table, rows *insertRowSource) (*ResultSet, error) {
	rowCount := rows.len()
	colIdx := make([]int, len(s.Cols))
	for i, name := range s.Cols {
		idx, err := t.ColIndex(name)
		if err != nil {
			return nil, err
		}
		colIdx[i] = idx
	}
	plan := env.planFor(s)
	compactUpsert := plan != nil && plan.singleUpsertSnapshot != nil
	beforeTriggers, afterTriggers := planTriggers(plan, env, s.Table, storage.TriggerInsert)
	hasBefore := len(beforeTriggers) > 0
	hasAfter := len(afterTriggers) > 0
	var beforeRunner, afterRunner *triggerListRunner
	if hasBefore {
		beforeRunner = &triggerListRunner{triggers: beforeTriggers}
	}
	if hasAfter {
		afterRunner = &triggerListRunner{triggers: afterTriggers}
	}
	var conflictStorage preparedOnConflict
	onConflictPrep, beforeUpdateRunner, afterUpdateRunner, err := prepareInsertOnConflict(env, s, t, &conflictStorage, compactUpsert)
	if err != nil {
		return nil, err
	}
	needsInsertRow := hasBefore || hasAfter || len(s.Returning) > 0
	adoptBlob := compactUpsert || (!needsInsertRow && onConflictPrep == nil && !s.OnConflictDoNothing && rowCount == 1)
	canUpdate := s.OnConflict.canUpdate()
	var direct []returningColumn
	var returningRows []Row
	if len(s.Returning) > 0 {
		if !hasBefore && !hasAfter && onConflictPrep == nil && env.triggerRow == nil {
			direct = bindReturningColumns(t, s.Returning)
		}
		returningRows = make([]Row, 0, rowCount)
	}
	var keys tableRowKeys
	if (needsInsertRow && direct == nil) || beforeUpdateRunner != nil || afterUpdateRunner != nil || (canUpdate && (!onConflictPrep.directExcluded || onConflictPrep.next != nil)) {
		keys = newTableRowKeys(t.Cols, strings.ToLower(s.Table)+".")
	}
	// Triggers and cascading conflict updates can change the FK target
	// between rows. See fkTargetCache.
	var fks *fkTargetCache
	if !hasBefore && !hasAfter && !canUpdate {
		fks = &fkTargetCache{}
	}
	var indexNames []string
	if !compactUpsert {
		indexNames = rawIndexNames(t)
		sort.Strings(indexNames)
	}
	// See executeInsertAllColumns: both are pure functions of the schema,
	// computed once per statement instead of per row.
	var constrainedBuf [16]int
	constrainedCols := constrainedColumnIndicesInto(t.Cols, constrainedBuf[:0])
	hasDefaults := tableHasDefaults(t.Cols)
	var defaults []insertColumnDefault
	if hasDefaults && rowCount > 1 && !hasBefore && !hasAfter {
		defaults = planInsertDefaults(t.Cols)
	}
	wal, err := beginWALAuto(env, s.Table)
	if err != nil {
		return nil, err
	}
	useRawTriggerBinding := rowCount > 1 && len(s.Returning) == 0
	var binding triggerRowBinding
	inserted := 0
	updated := 0
	// Reserve row headers once when every input row will be appended on
	// success. A trigger or ON CONFLICT can change how many rows are appended.
	if !hasBefore && !hasAfter && !s.OnConflictDoNothing && onConflictPrep == nil && rowCount > 1 {
		t.Rows = slices.Grow(t.Rows, rowCount)
	}
	arena := dmlRowArena{rowsPerBlock: min(rowCount, 64)}
	for ri := 0; ri < rowCount; ri++ {
		vals := rows.at(ri)
		if len(vals) != len(s.Cols) {
			return nil, fmt.Errorf("INSERT column/value mismatch")
		}
		if err := checkCtx(env.ctx); err != nil {
			return nil, err
		}
		row := arena.row(len(t.Cols))
		if hasDefaults {
			var err error
			if defaults != nil {
				err = applyInsertDefaults(env, row, t.Cols, defaults)
			} else {
				err = applyColumnDefaults(env, row, t.Cols)
			}
			if err != nil {
				return nil, err
			}
		}
		for i, idx := range colIdx {
			cv, err := evalInsertColumnValue(&env, vals[i], &t.Cols[idx], adoptBlob)
			if err != nil {
				return nil, err
			}
			row[idx] = cv
		}
		if err := assignAutoIncrement(t, row); err != nil {
			return nil, err
		}
		if s.OnConflictDoNothing || onConflictPrep != nil {
			skip, err := validateInsertNonUniqueConstraints(env, t, row, constrainedCols, fks, s.Ignore)
			if err != nil {
				return nil, err
			}
			if skip || s.OnConflictDoNothing && insertConflictsUniqueConstraint(t, row) {
				continue
			}
		}
		if onConflictPrep != nil {
			action, conflictRowID, err := onConflictPrep.firstConflict(t, row, compactUpsert)
			if err != nil {
				return nil, err
			}
			if action != nil {
				if action.clause.DoNothing {
					continue
				}
				didUpdate, retRow, err := applyOnConflictUpdate(env, s, t, conflictRowID, row, action, keys, indexNames, &wal, fks, beforeUpdateRunner, afterUpdateRunner)
				if err != nil {
					return nil, err
				}
				if didUpdate {
					updated++
					if len(s.Returning) > 0 && retRow != nil {
						returningRows = append(returningRows, retRow)
					}
				}
				continue
			}
		}
		if err := validateInsertRow(&env, t, row, constrainedCols, fks); err != nil {
			return nil, err
		}
		if needsInsertRow && direct == nil {
			if useRawTriggerBinding {
				if binding.newCols == nil {
					binding.newCols = indexInsertTriggerColumns(keys)
					binding.newValues = make([]any, len(keys.key))
				}
				copy(binding.newValues, row)
			} else {
				binding.newRow = buildTableRow(keys, row)
			}
		}
		if hasBefore {
			if err := beforeRunner.fireWithBinding(env, binding); err != nil {
				return nil, err
			}
		}
		if compactUpsert {
			indexNames = rawIndexNames(t)
			sort.Strings(indexNames)
		}
		if err := rows.appendInsertRow(&env, t, row, indexNames, &wal); err != nil {
			return nil, err
		}
		if hasAfter {
			if err := afterRunner.fireWithBinding(env, binding); err != nil {
				return nil, err
			}
		}
		if direct != nil {
			returningRows = append(returningRows, projectReturningColumns(direct, row))
		} else if len(s.Returning) > 0 {
			returningRows = append(returningRows, binding.newRow)
		}
		inserted++
	}
	return rows.finishInsert(env, s, t, &wal, inserted, updated, returningRows, direct)
}

func validateInsertRow(env *ExecEnv, t *storage.Table, row []any, constrainedCols []int, fks *fkTargetCache) error {
	if len(constrainedCols) != 0 || len(t.CheckConstraints) != 0 {
		if err := validateRowConstraintsWith(*env, t, row, -1, constrainedCols, fks); err != nil {
			return err
		}
	}
	if len(t.Indexes) != 0 {
		return t.CheckSecondaryIndexConstraints(row, -1)
	}
	return nil
}

// InsertResult describes only writes by the outer statement.
type InsertResult struct {
	LastID            int64
	Inserted, Updated int
}

func assignAutoIncrement(t *storage.Table, row []any) error {
	i := t.AutoIncrementIndex()
	if i < 0 || row[i] != nil {
		return nil
	}
	if t.AutoIncrementLast == math.MaxInt64 {
		return fmt.Errorf("AUTOINCREMENT exhausted on table %q", t.Name)
	}
	row[i] = intResult(t.AutoIncrementLast + 1)
	return nil
}

func (rows *insertRowSource) appendInsertRow(env *ExecEnv, t *storage.Table, row []any, indexNames []string, wal *walAuto) error {
	if i := t.AutoIncrementIndex(); i >= 0 {
		id, ok := constraintInteger(row[i])
		if !ok {
			return fmt.Errorf("invalid AUTOINCREMENT value in column %q", t.Cols[i].Name)
		}
		rows.lastID = id
		t.AutoIncrementLast = max(t.AutoIncrementLast, id)
	}
	rowID := len(t.Rows)
	t.Rows = appendInsertHeader(t.Rows, row)
	if len(indexNames) != 0 {
		if err := t.InsertSecondaryIndexRow(rowID, row, indexNames); err != nil {
			return err
		}
	}
	if wal.active() {
		return wal.logInsert(*env, rowID, row, t.Cols)
	}
	return nil
}

// Grow long streams of individual inserts in two steps per doubling.
// Row headers contain three machine words. Repeatedly copying them can
// cost more than the cells of a narrow table during a large import.
func appendInsertHeader(rows [][]any, row []any) [][]any {
	n := len(rows)
	if n == cap(rows) && n >= 4096 && n <= math.MaxInt/2 {
		base := 1 << (bits.Len(uint(n)) - 1)
		next := base + base/2
		if n >= next {
			next = base * 2
		}
		grown := make([][]any, n, next)
		copy(grown, rows)
		rows = grown
	}
	return append(rows, row)
}

func (rows *insertRowSource) finishInsert(env ExecEnv, s *Insert, t *storage.Table, wal *walAuto, inserted, updated int, returningRows []Row, direct []returningColumn) (*ResultSet, error) {
	if err := wal.commit(); err != nil {
		return nil, err
	}
	plan := env.planFor(s)
	if inserted > 0 || (updated > 0 && (plan == nil || !plan.unchangedUpsert)) {
		if inserted > 0 && updated == 0 {
			tryFastPathAppend(env, s.Table, t, inserted)
			t.MarkDirtyFrom(len(t.Rows) - inserted)
		} else if inserted > 0 {
			t.MarkDirtyFrom(-1)
		}
		t.Version++
		t.InvalidateStats()
		markDependentMaterializedViewsStale(env, s.Table)
	}
	var result *ResultSet
	if direct != nil {
		result = &ResultSet{Cols: returningOutputCols(t.Cols, s.Returning), Rows: returningRows}
	} else if len(s.Returning) > 0 {
		var err error
		result, err = projectReturningRows(env, t.Cols, s.Returning, returningRows)
		if err != nil {
			return nil, err
		}
	}
	if t.AutoIncrementIndex() >= 0 || s.OnConflictDoNothing || s.OnConflict != nil || s.Select != nil || len(s.Returning) != 0 {
		if result == nil {
			result = &ResultSet{}
		}
		if t.AutoIncrementIndex() >= 0 {
			result.Insert = &InsertResult{LastID: rows.lastID, Inserted: inserted, Updated: updated}
		} else {
			result.insertCount = inserted + updated
		}
	}
	return result, nil
}

// insertConflictsUniqueConstraint reports precisely the conflict classes that
// ON CONFLICT DO NOTHING may suppress: a PRIMARY KEY/UNIQUE column or an
// explicitly-created unique index. NOT NULL, type and FOREIGN KEY failures
// intentionally remain ordinary errors and are validated afterwards.
func insertConflictsUniqueConstraint(t *storage.Table, row []any) bool {
	for colIdx, col := range t.Cols {
		if colIdx >= len(row) || isNull(row[colIdx]) {
			continue
		}
		if (col.Constraint == storage.PrimaryKey || col.Constraint == storage.Unique) && constraintValueExists(t, colIdx, row[colIdx], -1) {
			return true
		}
	}
	// Non-conflict failures fall through to normal validation, which
	// propagates the error and rolls back the statement.
	_, duplicate := t.CheckSecondaryIndexConstraints(row, -1).(storage.UniqueIndexViolation)
	return duplicate
}

// validateInsertNonUniqueConstraints checks errors that ON CONFLICT cannot
// suppress before looking for a duplicate key. The normal full validator still
// runs for rows that will be inserted, preserving its established error order.
func validateInsertNonUniqueConstraints(env ExecEnv, t *storage.Table, row []any, constrainedCols []int, fks *fkTargetCache, ignore bool) (bool, error) {
	for _, colIdx := range constrainedCols {
		col := t.Cols[colIdx]
		if colIdx >= len(row) {
			return false, fmt.Errorf("row missing constrained column %q", col.Name)
		}
		if ignore && (col.NotNull || col.Constraint == storage.PrimaryKey) && isNull(row[colIdx]) {
			return true, nil
		}
		if col.NotNull && isNull(row[colIdx]) {
			return false, fmt.Errorf("NOT NULL column %q cannot be NULL", col.Name)
		}
		switch col.Constraint {
		case storage.PrimaryKey:
			if isNull(row[colIdx]) {
				return false, fmt.Errorf("PRIMARY KEY column %q cannot be NULL", col.Name)
			}
		case storage.ForeignKey:
			if err := validateOneRowConstraint(env, t, row, -1, colIdx, fks); err != nil {
				return false, err
			}
		}
	}
	err := validateCheckConstraints(env, t, row)
	if _, violation := err.(checkViolation); ignore && violation {
		return true, nil
	}
	return false, err
}

// tryFastPathAppend opportunistically hands the rows this INSERT statement
// just appended to t.Rows straight to the storage backend via
// db.AppendRowsFast, which -- for a ModePagedIndex backend only -- writes
// them incrementally into the on-disk B+Trees (cost proportional to
// newRowCount, not to the table's existing size) instead of leaving them to
// be picked up by the next db.Sync's full backend.SaveTable rewrite (cost
// proportional to the whole table). See AppendRowsFast's doc comment.
//
// This never affects the statement's outcome or in-memory bookkeeping: the
// rows are already durably reflected in t.Rows and the WAL by the time this
// runs (both happen unchanged, above). ok=false (no paged-index backend
// attached, or the table has no backend catalog entry yet) and ok=true with
// a non-nil err (the fast path was attempted and failed, e.g. a transient
// backend/IO error) are both silently ignored: either way, t.Version keeps
// incrementing as it always did, so the existing Sync()-driven
// backend.SaveTable path -- unchanged -- remains the durability backstop
// for these rows, exactly as if this fast path did not exist. Swallowing
// the error here (rather than failing the statement) preserves INSERT's
// existing error semantics -- constraint/type errors are the only way
// INSERT fails, exactly as before this fast path existed.
func tryFastPathAppend(env ExecEnv, tableName string, t *storage.Table, newRowCount int) {
	if newRowCount <= 0 || newRowCount > len(t.Rows) {
		return
	}
	newRows := t.Rows[len(t.Rows)-newRowCount:]
	_, _ = env.db.AppendRowsFast(env.tenant, tableName, newRows)
}

// applyColumnDefaults initializes an INSERT row before explicitly named
// columns overwrite their positions. Defaults are copied before coercion so a
// BLOB default can never be shared and mutated through a stored row.
// tableHasDefaults reports whether any column of t declares a default value.
// Whether a table has any default-valued column is a pure function of its
// schema, invariant for the whole statement — computed once per INSERT here
// instead of applyColumnDefaults re-scanning every column of the table on
// every single row when the answer is always "no defaults to apply".
func tableHasDefaults(cols []storage.Column) bool {
	for _, c := range cols {
		if c.HasDefault {
			return true
		}
	}
	return false
}

// emptyConstrainedCols is the shared result for a table without constrained
// columns. It has no capacity, so any append allocates and it is never written.
var emptyConstrainedCols = []int{}

// constrainedColumnIndicesInto returns, in ascending column-index order, every
// column validateOneRowConstraint could ever reject (NOT NULL or a
// PRIMARY KEY/UNIQUE/FOREIGN KEY constraint). INSERT always validates every
// inserted row against the table's full constraint set, but passing this
// instead of a nil changedCols to validateRowConstraintsWith turns that
// per-row loop from O(len(t.Cols)) into O(constrained-column-count): most
// columns of most tables carry no constraint at all, and
// validateOneRowConstraint's own early return for them still costs a
// function call and two field reads per column per row. Ascending order
// preserves validateRowConstraintsWith's existing first-failure-wins error
// semantics, same as ranging over t.Cols directly did.
func constrainedColumnIndicesInto(cols []storage.Column, dst []int) []int {
	// Always non-nil, even when empty: validateRowConstraintsWith treats a
	// nil changedCols as "no restriction, check every column" -- an empty
	// slice for a table with zero constrained columns must instead mean
	// "nothing to check", not accidentally re-trigger the full scan this
	// function exists to avoid.
	idx := dst[:0]
	for i, c := range cols {
		if c.NotNull || c.Constraint != storage.NoConstraint {
			idx = append(idx, i)
		}
	}
	if len(idx) == 0 {
		return emptyConstrainedCols
	}
	return idx
}

func applyColumnDefaults(env ExecEnv, row []any, cols []storage.Column) error {
	for i, col := range cols {
		if !col.HasDefault {
			continue
		}
		cv, err := coerceColumnDefault(env, col)
		if err != nil {
			return err
		}
		row[i] = cv
	}
	return nil
}

type insertColumnDefault struct {
	col    int
	value  any
	cached bool
}

func planInsertDefaults(cols []storage.Column) []insertColumnDefault {
	for _, col := range cols {
		if col.HasDefault && !immutableInsertDefault(col.DefaultValue) {
			if _, blob := col.DefaultValue.([]byte); !blob {
				// A custom conversion can change other defaults between rows.
				return nil
			}
		}
	}
	var defaults []insertColumnDefault
	for i, col := range cols {
		if col.HasDefault {
			defaults = append(defaults, insertColumnDefault{col: i})
		}
	}
	return defaults
}

// This statement-local list skips columns without defaults. Coercion remains
// lazy so row-shape errors, cancellation and default failures keep their order.
// Both the input and the result must be primitive to be reused. Mutable defaults
// and custom conversions retain their per-row ownership and behavior.
func applyInsertDefaults(env ExecEnv, row []any, cols []storage.Column, defaults []insertColumnDefault) error {
	for i := range defaults {
		entry := &defaults[i]
		if !entry.cached {
			col := cols[entry.col]
			value, err := coerceColumnDefault(env, col)
			if err != nil {
				return err
			}
			row[entry.col] = value
			if immutableInsertDefault(col.DefaultValue) && immutableInsertDefault(value) {
				entry.value, entry.cached = value, true
			}
		} else {
			row[entry.col] = entry.value
		}
	}
	return nil
}

func coerceColumnDefault(env ExecEnv, col storage.Column) (any, error) {
	value := col.DefaultValue
	if col.DefaultTimestamp {
		now := envNow(env).UTC().Truncate(time.Second)
		if col.Type == storage.DateTimeType || col.Type == storage.TimestampType {
			value = now
		} else {
			value = now.Format(time.DateTime)
		}
	}
	if blob, ok := value.([]byte); ok {
		value = append([]byte(nil), blob...)
	}
	out, err := coerceColumnValue(value, col)
	if err != nil {
		return nil, fmt.Errorf("default for column %q: %w", col.Name, err)
	}
	return out, nil
}

func immutableInsertDefault(value any) bool {
	switch value.(type) {
	case nil, string, bool, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, uintptr, float32, float64:
		return true
	default:
		return false
	}
}

// validateRowConstraints checks row's constrained columns (NOT NULL,
// PRIMARY KEY, UNIQUE, FOREIGN KEY) against t's schema.
//
// changedCols controls which columns are actually checked:
//   - nil means "every constrained column", which INSERT always passes since
//     a freshly-built row has no prior state to diff against and every
//     column's value is new.
//   - a non-nil slice (empty or not) restricts the check to just those column
//     indices. UPDATE call sites use this: a column whose value didn't
//     change by this statement was already valid before it ran (nothing else
//     in the same statement can have invalidated it — see the call sites for
//     why), so re-validating it is redundant work, including the FOREIGN KEY
//     case's db.Get/ColIndex/constraint-index lookup against the referenced
//     table. Byte-identical error behavior versus the pre-scoping full scan
//     requires changedCols to be sorted ascending: this function still visits
//     columns in that order, matching the original range over t.Cols, so
//     when more than one changed column is in violation the same one wins.
func validateRowConstraints(env ExecEnv, t *storage.Table, row []any, excludeRow int, changedCols []int) error {
	return validateRowConstraintsWith(env, t, row, excludeRow, changedCols, nil)
}

// fkTarget is one resolved FOREIGN KEY reference: the parent table and the
// position of the referenced column in it.
type fkTarget struct {
	table  *storage.Table
	colIdx int
	index  *constraintIndexEntry
	err    error
}

// fkTargetCache resolves each FOREIGN KEY column's parent table and column
// index once per statement rather than once per row.
//
// Both are pure functions of the column's *storage.ForeignKeyRef, which is
// part of the schema, so within one statement the answer is fixed — but
// getting it costs a db.Get, and in the disk-backed storage modes a db.Get for
// a parent table that is not resident is a *backend load of that whole table*.
// Paying it per row turned a bulk INSERT into one parent load per inserted row.
//
// Callers must only supply a cache when no trigger can run between rows: a
// trigger body may execute DDL, and dropping and recreating the parent table
// mid-statement would leave a cached pointer addressing the old one. See
// executeInsertAllColumns for the gate.
type fkTargetCache struct {
	targets map[*storage.ForeignKeyRef]fkTarget
}

// resolve returns the parent table and referenced column index for ref,
// consulting the cache when one is supplied.
func (c *fkTargetCache) resolve(env ExecEnv, col storage.Column) fkTarget {
	if c != nil && c.targets != nil {
		if hit, ok := c.targets[col.ForeignKey]; ok {
			return hit
		}
	}
	var out fkTarget
	refTable, err := env.db.Get(env.tenant, col.ForeignKey.Table)
	if err != nil {
		out.err = fmt.Errorf("FOREIGN KEY column %q references missing table %q", col.Name, col.ForeignKey.Table)
	} else if refIdx, idxErr := refTable.ColIndex(col.ForeignKey.Column); idxErr != nil {
		out.err = fmt.Errorf("FOREIGN KEY column %q references missing column %q.%q", col.Name, col.ForeignKey.Table, col.ForeignKey.Column)
	} else {
		out.table, out.colIdx = refTable, refIdx
		out.index = getConstraintIndex(refTable, refIdx)
	}
	if c != nil {
		if c.targets == nil {
			c.targets = make(map[*storage.ForeignKeyRef]fkTarget, 1)
		}
		c.targets[col.ForeignKey] = out
	}
	return out
}

func validateRowConstraintsWith(env ExecEnv, t *storage.Table, row []any, excludeRow int, changedCols []int, fks *fkTargetCache) error {
	if changedCols == nil {
		for colIdx := range t.Cols {
			if err := validateOneRowConstraint(env, t, row, excludeRow, colIdx, fks); err != nil {
				return err
			}
		}
		return validateCheckConstraints(env, t, row)
	}
	for _, colIdx := range changedCols {
		if err := validateOneRowConstraint(env, t, row, excludeRow, colIdx, fks); err != nil {
			return err
		}
	}
	return validateCheckConstraints(env, t, row)
}

// validateOneRowConstraint is validateRowConstraints's per-column body,
// factored out so the "check everything" (INSERT) and "check only the
// changed columns" (UPDATE) loops share identical logic and error text.
func validateOneRowConstraint(env ExecEnv, t *storage.Table, row []any, excludeRow int, colIdx int, fks *fkTargetCache) error {
	col := t.Cols[colIdx]
	if colIdx >= len(row) {
		return fmt.Errorf("row missing constrained column %q", col.Name)
	}
	val := row[colIdx]
	if col.NotNull && isNull(val) {
		return fmt.Errorf("NOT NULL column %q cannot be NULL", col.Name)
	}
	if col.Constraint == storage.NoConstraint {
		return nil
	}
	switch col.Constraint {
	case storage.PrimaryKey:
		if isNull(val) {
			return fmt.Errorf("PRIMARY KEY column %q cannot be NULL", col.Name)
		}
		if constraintValueExists(t, colIdx, val, excludeRow) {
			return fmt.Errorf("duplicate PRIMARY KEY value for column %q", col.Name)
		}
	case storage.Unique:
		if isNull(val) {
			return nil
		}
		if constraintValueExists(t, colIdx, val, excludeRow) {
			return fmt.Errorf("duplicate UNIQUE value for column %q", col.Name)
		}
	case storage.ForeignKey:
		if isNull(val) {
			return nil
		}
		if col.ForeignKey == nil {
			return fmt.Errorf("FOREIGN KEY column %q has no reference target", col.Name)
		}
		target := fks.resolve(env, col)
		if target.err != nil {
			return target.err
		}
		index := target.index
		// A self-referencing multi-row INSERT grows the target table while this
		// statement runs, so refresh its cached derived index for every row. An
		// external parent cannot change under Execute's write lock, and can keep
		// using the entry resolved once above for the whole statement.
		if target.table == t {
			index = getConstraintIndex(t, target.colIdx)
		}
		if !constraintIndexValueExists(index, val, -1) {
			return fmt.Errorf("FOREIGN KEY violation on column %q: value %v not found in %s.%s", col.Name, val, col.ForeignKey.Table, col.ForeignKey.Column)
		}
	}
	return nil
}

// constraintIndexSet caches, per column of one table, a hash map from an
// already-used column value to the row indices holding it. This turns
// PRIMARY KEY / UNIQUE / FOREIGN KEY existence checks from an O(n) scan of
// the whole table (paid on every INSERT/UPDATE) into an O(1) lookup — the
// difference between ~10s and ~10ms when bulk-inserting 10k rows into a
// table that already has 100k.
//
// It is stored on the table itself, through storage.Table's derived-state
// slot, and guarded by that table's own lock. It used to live in a
// process-global map keyed by (*storage.Table, column), which meant that a
// write to any table in the process contended with every other, that
// maintaining one row cost a scan of every cached column of every table, and
// that nothing was ever released — see storage.Table.derived for the full
// account.
//
// Maintenance is incremental rather than invalidate-and-rebuild-on-any-
// change, because a naive "rebuild when table.Version changes" cache would
// pay the full O(n) rebuild on literally every row of a multi-row INSERT
// (each row bumps Version), erasing the benefit entirely:
//   - INSERT only appends, so getConstraintIndex just indexes whatever rows
//     have been added since rowCount was last recorded — including rows
//     added earlier in the very same multi-row INSERT statement.
//   - UPDATE overwrites a row in place without changing the row count, so
//     it can't be detected by growth; patchConstraintIndexRow moves that
//     one row from its old value's bucket to its new one directly.
//   - DELETE removes rows and shifts every subsequent row's index, which
//     the incremental scheme can't reconcile cheaply, so
//     invalidateConstraintIndexes drops the cache outright and the next
//     check rebuilds it from scratch.
type constraintIndexSet struct {
	checks       *tableCheckPlan
	cols         map[int]*constraintIndexEntry
	integerOrder map[int]integerOrderProof
}

type constraintIndexEntry struct {
	rowCount int // rows already reflected in `rows`, i.e. t.Rows[:rowCount]
	// rows maps a column value (comparableKeyPart) to the row holding it. A
	// value >= 0 is that row's index, which is the case for every PRIMARY KEY
	// and UNIQUE key -- the columns this cache exists for. A negative value v
	// addresses the bucket multi[^v], used only while a key is held by two or
	// more rows (a FOREIGN KEY parent column that is not unique).
	//
	// Keeping the single-row case inline instead of as a one-element []int
	// matters twice: building the index no longer allocates once per distinct
	// key, and cloning it for a transaction (CloneDerived) is a flat map copy
	// with no per-key fix-up.
	rows map[any]int
	// base, when non-nil, holds keys this entry reads through to but never
	// writes: the map of the entry it was borrowed from (see borrow). rows is
	// then only this entry's changes on top of base, and a key that base holds
	// but this entry has removed carries the value constraintRowTombstone in
	// rows. A borrowed base always holds row indexes (>= 0) only.
	base map[any]int
	// mid, only ever set together with base, is a second read-only layer
	// between rows and base: the changes of the entries this one descends
	// from. Like rows it may hold tombstones for keys of base. Lookups go
	// rows, then mid, then base. It exists so that lending an overlay does not
	// copy the overlay: see borrow.
	mid map[any]int
	// lent is set on an entry whose rows map a borrower now uses as its base.
	// That map must not change any more, so the entry copies it before its own
	// next write (own).
	lent      bool
	multi     [][]int // buckets with two or more rows, in insertion order
	freeMulti []int   // indexes into multi whose bucket shrank back to one row
	// Maintained with the cache, not table.Version: signed point updates must
	// not rescan the entire column after every write to prove seek safety.
	nonIntegerRows int
	maxValue       any // first table-order integer maximum, preserving int/int64
	maxRow         int
	maxKnown       bool
}

func newConstraintIndexEntry(sizeHint int) *constraintIndexEntry {
	return &constraintIndexEntry{rows: make(map[any]int, sizeHint), maxKnown: true}
}

// constraintRowTombstone marks, in an overlay entry's rows map, a key that its
// base holds but that has since been removed.
const constraintRowTombstone = math.MinInt

// get returns the value recorded for key: a row index (>= 0), or the negative
// reference to a multi bucket. The second result is false when the key is not
// held.
func (e *constraintIndexEntry) get(key any) (int, bool) {
	if v, ok := e.rows[key]; ok {
		if v == constraintRowTombstone {
			return 0, false
		}
		return v, true
	}
	return e.lower(key)
}

// lower is get without e's own changes: what the read-only layers hold for key.
func (e *constraintIndexEntry) lower(key any) (int, bool) {
	if e.base == nil {
		return 0, false
	}
	if v, ok := e.mid[key]; ok {
		if v == constraintRowTombstone {
			return 0, false
		}
		return v, true
	}
	v, ok := e.base[key]
	return v, ok
}

// unset removes key. Over a borrowed base the removal has to be recorded, since
// the base itself cannot change.
func (e *constraintIndexEntry) unset(key any) {
	if _, below := e.lower(key); below {
		e.rows[key] = constraintRowTombstone
		return
	}
	delete(e.rows, key)
}

// own makes the rows map private to e before a write. An entry whose map was
// lent to a borrower keeps that map exactly as it was and continues on a copy.
func (e *constraintIndexEntry) own() {
	if e.lent {
		e.rows = maps.Clone(e.rows)
		e.lent = false
	}
}

// flatRows returns a new map holding every key e currently holds, with the
// overlay applied. The result shares nothing with e.
func (e *constraintIndexEntry) flatRows() map[any]int {
	if e.base == nil {
		return maps.Clone(e.rows)
	}
	out := make(map[any]int, len(e.base)+len(e.mid)+len(e.rows))
	maps.Copy(out, e.base)
	for _, layer := range [2]map[any]int{e.mid, e.rows} {
		for k, v := range layer {
			if v == constraintRowTombstone {
				delete(out, k)
			} else {
				out[k] = v
			}
		}
	}
	return out
}

// mergedOverlay returns a new map equal to rows applied on top of mid: the one
// read-only layer that stands for both over e.base.
func (e *constraintIndexEntry) mergedOverlay() map[any]int {
	out := make(map[any]int, len(e.mid)+len(e.rows))
	maps.Copy(out, e.mid)
	for k, v := range e.rows {
		if v == constraintRowTombstone {
			if _, inBase := e.base[k]; !inBase {
				delete(out, k)
				continue
			}
		}
		out[k] = v
	}
	return out
}

// add records that row holds key, after any rows already recorded for it.
func (e *constraintIndexEntry) add(key any, row int) {
	e.own()
	cur, ok := e.get(key)
	switch {
	case !ok:
		e.rows[key] = row
	case cur >= 0:
		e.rows[key] = e.newBucket(cur, row)
	default:
		slot := ^cur
		e.multi[slot] = append(e.multi[slot], row)
	}
}

// newBucket allocates a two-row bucket and returns the rows-map value that
// addresses it.
func (e *constraintIndexEntry) newBucket(first, second int) int {
	if n := len(e.freeMulti); n > 0 {
		slot := e.freeMulti[n-1]
		e.freeMulti = e.freeMulti[:n-1]
		e.multi[slot] = append(e.multi[slot][:0], first, second)
		return ^slot
	}
	e.multi = append(e.multi, []int{first, second})
	return ^(len(e.multi) - 1)
}

// remove drops row from key's rows, if present. The remaining rows keep their
// order; a bucket that falls to one row collapses back to the inline form.
func (e *constraintIndexEntry) remove(key any, row int) {
	e.own()
	cur, ok := e.get(key)
	if !ok {
		return
	}
	if cur >= 0 {
		if cur == row {
			e.unset(key)
		}
		return
	}
	slot := ^cur
	bucket := e.multi[slot]
	for i, ri := range bucket {
		if ri != row {
			continue
		}
		bucket = append(bucket[:i], bucket[i+1:]...)
		if len(bucket) == 1 {
			e.rows[key] = bucket[0]
			e.multi[slot] = bucket[:0]
			e.freeMulti = append(e.freeMulti, slot)
		} else {
			e.multi[slot] = bucket
		}
		return
	}
}

// appendRows appends every row holding key to dst, in bucket order, and
// reports whether the key was present.
func (e *constraintIndexEntry) appendRows(dst []int, key any) ([]int, bool) {
	cur, ok := e.get(key)
	if !ok {
		return dst, false
	}
	if cur >= 0 {
		return append(dst, cur), true
	}
	return append(dst, e.multi[^cur]...), true
}

// exists reports whether key is held by any row other than excludeRow.
func (e *constraintIndexEntry) exists(key any, excludeRow int) bool {
	cur, ok := e.get(key)
	if !ok {
		return false
	}
	if cur >= 0 {
		return cur != excludeRow
	}
	for _, ri := range e.multi[^cur] {
		if ri != excludeRow {
			return true
		}
	}
	return false
}

// clone returns a copy that shares no mutable state with e. The rows map holds
// only ints, so maps.Clone copies it without touching individual keys; the
// multi buckets are packed into one backing array with their capacity clipped,
// so appending to one bucket can never write into its neighbour.
func (e *constraintIndexEntry) clone() *constraintIndexEntry {
	c := *e
	c.rows = e.flatRows()
	c.base, c.mid = nil, nil
	c.lent = false
	c.freeMulti = slices.Clone(e.freeMulti)
	if len(e.multi) > 0 {
		total := 0
		for _, b := range e.multi {
			total += len(b)
		}
		backing := make([]int, total)
		c.multi = make([][]int, len(e.multi))
		off := 0
		for i, b := range e.multi {
			n := copy(backing[off:], b)
			c.multi[i] = backing[off : off+n : off+n]
			off += n
		}
	}
	return &c
}

// borrow returns an entry holding the same keys as e that reads through to e's
// map instead of copying it, or false when e cannot be lent because it has
// multi-row buckets (their slices are appended to in place, so they are copied
// by clone instead).
//
// Both entries keep working independently afterwards: the borrower writes only
// to its own overlay, and e copies the lent map before it next changes it (see
// own). When e is itself an overlay the borrower shares e's base and copies just
// e's changes, unless there are enough of them that starting afresh from a flat
// map is cheaper than carrying them forward.
func (e *constraintIndexEntry) borrow() (*constraintIndexEntry, bool) {
	if len(e.multi) > 0 {
		return nil, false
	}
	c := *e
	c.multi, c.freeMulti, c.lent = nil, nil, false
	switch {
	case e.base == nil:
		e.lent = true
		c.base = e.rows
		c.rows = make(map[any]int)
	case len(e.rows) <= constraintOverlayCarry:
		// A handful of changes: carry them over by copying.
		c.rows = maps.Clone(e.rows)
	case len(e.mid)+len(e.rows) > max(constraintOverlayMinDelta, len(e.base)/constraintOverlayDeltaDivisor):
		c.base, c.mid = nil, nil
		c.rows = e.flatRows()
	case e.mid == nil:
		// Lend the changes themselves as the borrower's middle layer.
		e.lent = true
		c.mid = e.rows
		c.rows = make(map[any]int)
	default:
		c.mid = e.mergedOverlay()
		c.rows = make(map[any]int)
	}
	return &c, true
}

// An overlay is carried over to the next borrower while it stays small; beyond
// the larger of constraintOverlayMinDelta and 1/constraintOverlayDeltaDivisor
// of its base, carrying it would cost about as much as copying the whole map,
// so it is folded into a flat map instead.
//
// Carrying is itself layered so that a chain of small transactions does not copy
// the whole overlay at every borrow: up to constraintOverlayCarry changes are
// copied, more are moved into the read-only middle layer, which is rebuilt only
// once per constraintOverlayCarry changes.
const (
	constraintOverlayCarry        = 32
	constraintOverlayMinDelta     = 1024
	constraintOverlayDeltaDivisor = 32
)

// buckets expands the index into the key -> rows view it had before the
// inline single-row form existed. Tests use it to compare against a model.
func (e *constraintIndexEntry) buckets() map[any][]int {
	flat := e.flatRows()
	out := make(map[any][]int, len(flat))
	for k := range flat {
		out[k], _ = e.appendRows(nil, k)
	}
	return out
}

func (e *constraintIndexEntry) observeMaximum(value any, row int) {
	if !e.maxKnown {
		return
	}
	v, ok := constraintInteger(value)
	if !ok {
		return
	}
	old, have := constraintInteger(e.maxValue)
	if !have || v > old || (v == old && row < e.maxRow) {
		e.maxValue, e.maxRow = value, row
	}
}

func constraintInteger(value any) (int64, bool) {
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int64:
		return v, true
	default:
		return 0, false
	}
}

func constraintNonInteger(value any) int {
	if value == nil || isIntegerSQLValue(value) {
		return 0
	}
	return 1
}

func constraintIndexValueExists(index *constraintIndexEntry, val any, excludeRow int) bool {
	return index.exists(comparableKeyPart(val), excludeRow)
}

// CloneDerived implements storage.DerivedCloner, so a per-transaction table
// clone (storage.cloneTable, invoked by every db.Begin()) can start with an
// already-built constraint index instead of forcing the transaction's first
// constrained INSERT/UPDATE to rebuild it from scratch by rescanning every
// row -- which, across many short transactions against one growing table,
// used to make total constraint-checking work O(transactions x table_size)
// instead of O(table_size) amortized.
//
// Every map and slice (set.cols itself, each entry's rows map and multi
// buckets) is copied rather than referenced, matching DerivedCloner's
// contract that the clone and the original must share no mutable state:
// getConstraintIndex/patchConstraintIndexRow/patchConstraintIndexSwapRemove
// all mutate these in place, and the cloned table's rows diverge
// independently from the source's the moment either one is next written.
// BorrowDerived implements storage.DerivedBorrower: the same state as
// CloneDerived, handed to the copy of a table without duplicating the key maps.
// A transaction that updates one row of a table with a hundred thousand rows no
// longer starts by copying the hash of every key in it.
func (set *constraintIndexSet) BorrowDerived() (any, bool) {
	// Refuse the complete set before lending any column. A partial attempt
	// would mark earlier entries as lent even though their borrowers are
	// discarded, forcing those lenders to copy their maps on the next write.
	for _, entry := range set.cols {
		if len(entry.multi) > 0 {
			return nil, false
		}
	}
	borrowed := &constraintIndexSet{cols: make(map[int]*constraintIndexEntry, len(set.cols))}
	for colIdx, entry := range set.cols {
		b, ok := entry.borrow()
		if !ok {
			return nil, false
		}
		borrowed.cols[colIdx] = b
	}
	return borrowed, true
}

func (set *constraintIndexSet) CloneDerived() any {
	cloned := &constraintIndexSet{cols: make(map[int]*constraintIndexEntry, len(set.cols))}
	for colIdx, entry := range set.cols {
		cloned.cols[colIdx] = entry.clone()
	}
	return cloned
}

// constraintIndexSetOf returns the table's cached set, creating it when
// create is true. The caller must hold t.DerivedLock.
func constraintIndexSetOf(t *storage.Table, create bool) *constraintIndexSet {
	set, _ := t.Derived().(*constraintIndexSet)
	if set == nil && create {
		set = &constraintIndexSet{cols: make(map[int]*constraintIndexEntry, 1)}
		t.SetDerived(set)
	}
	return set
}

func getConstraintIndex(t *storage.Table, colIdx int) *constraintIndexEntry {
	t.DerivedLock()
	defer t.DerivedUnlock()

	set := constraintIndexSetOf(t, true)
	e := set.cols[colIdx]
	if e == nil || e.rowCount > len(t.Rows) {
		// First use for this column, or the table shrank (DELETE already
		// invalidates explicitly; this is a defensive fallback in case some
		// row-removing path doesn't).
		e = newConstraintIndexEntry(len(t.Rows))
		set.cols[colIdx] = e
	}
	extendConstraintIndex(t, colIdx, e)
	return e
}

// Caller holds the table's derived-state lock.
func extendConstraintIndex(t *storage.Table, colIdx int, e *constraintIndexEntry) {
	for i := e.rowCount; i < len(t.Rows); i++ {
		r := t.Rows[i]
		if colIdx >= len(r) || r[colIdx] == nil {
			continue
		}
		e.add(comparableKeyPart(r[colIdx]), i)
		e.nonIntegerRows += constraintNonInteger(r[colIdx])
		e.observeMaximum(r[colIdx], i)
	}
	e.rowCount = len(t.Rows)
}

// currentConstraintIndex returns the table's cache entry for colIdx if one
// exists, brought up to date with the table, without ever building one from
// scratch. Point DELETE uses this to avoid allocating an O(n) hash map on the
// first operation after loading a table; a cold delete can scan one key column
// once and still avoid the much larger rollback clone.
//
// An entry that merely lags behind appended rows is caught up rather than
// treated as cold: every INSERT leaves its table's entry one row behind until
// the next constrained check, so refusing a lagging entry sent every
// INSERT-then-DELETE pair down the cold path, which scanned the whole key column
// and then dropped the entry, making the next INSERT rebuild it in full.
// Catching up costs only the rows added since, which is the work the next
// getConstraintIndex would do anyway.
func currentConstraintIndex(t *storage.Table, colIdx int) *constraintIndexEntry {
	t.DerivedLock()
	defer t.DerivedUnlock()
	set := constraintIndexSetOf(t, false)
	if set == nil {
		return nil
	}
	entry := set.cols[colIdx]
	if entry == nil || entry.rowCount > len(t.Rows) {
		return nil
	}
	extendConstraintIndex(t, colIdx, entry)
	return entry
}

// invalidateConstraintIndexes drops every cached constraint index for a
// table. Call before any operation that can remove or reorder existing rows
// (DELETE) or replace the table wholesale (DROP TABLE) — the incremental
// index only knows how to grow by appending or patch a single row in place.
func invalidateConstraintIndexes(t *storage.Table) {
	// Every caller is a statement under the content write lock. With nothing cached
	// (a table without PRIMARY KEY or UNIQUE constraints, like a RAG chunk table)
	// there is nothing to drop, and the derived-state lock, which a Sync holds
	// while it copies the search images, is not touched.
	if t == nil || !t.HasDerivedState() {
		return
	}
	t.DerivedLock()
	t.SetDerived(nil)
	t.DerivedUnlock()
}

// patchConstraintIndexRow updates every cached constraint index for a table
// after row rowIdx is overwritten in place (UPDATE), moving it from its old
// value's bucket to its new one instead of invalidating the whole cache.
func patchConstraintIndexRow(t *storage.Table, rowIdx int, oldRow, newRow []any) {
	if !t.HasDerivedState() { // under the content write lock; see invalidateConstraintIndexes
		return
	}
	t.DerivedLock()
	defer t.DerivedUnlock()
	set := constraintIndexSetOf(t, false)
	if set == nil {
		return
	}
	for colIdx, e := range set.cols {
		if rowIdx >= e.rowCount || colIdx >= len(oldRow) || colIdx >= len(newRow) {
			continue
		}
		oldVal, newVal := oldRow[colIdx], newRow[colIdx]
		// SQL-equal numbers can have different Go map keys (int/int64/float64).
		if rawEqual(oldVal, newVal) && reflect.TypeOf(oldVal) == reflect.TypeOf(newVal) {
			continue
		}
		e.nonIntegerRows += constraintNonInteger(newVal) - constraintNonInteger(oldVal)
		if e.maxValue != nil && e.maxRow == rowIdx {
			e.maxKnown, e.maxValue = false, nil
		}
		e.observeMaximum(newVal, rowIdx)
		if oldVal != nil {
			removeConstraintIndexBucketEntry(e, oldVal, rowIdx)
		}
		if newVal != nil {
			e.add(comparableKeyPart(newVal), rowIdx)
		}
	}
}

// patchConstraintIndexSwapRemove updates every cached constraint index after
// a point DELETE removes deleteRowID via swap-and-pop: lastRow (the table's
// last row, previously at lastRowID) now lives at deleteRowID, and lastRowID
// no longer exists. Call this before table.Rows is mutated, passing the
// table's pre-delete row count as oldLen.
//
// Only an entry that is fully caught up with the table (e.rowCount ==
// oldLen) can be patched from just these two rows' old and new values -- a
// partial entry may already have indexed deleteRowID's old value without
// having reached lastRowID yet, and patching it from these two rows alone
// would leave it internally inconsistent. An entry that lags is therefore
// extended to oldLen first; only one that claims more rows than the table has
// (which a consistent cache never does) is dropped, exactly like
// invalidateConstraintIndexes but scoped to the one column rather than every
// column on the table.
func patchConstraintIndexSwapRemove(t *storage.Table, deleteRowID int, deletedRow []any, lastRowID int, lastRow []any, oldLen int) {
	t.DerivedLock()
	defer t.DerivedUnlock()
	set := constraintIndexSetOf(t, false)
	if set == nil {
		return
	}
	for colIdx, e := range set.cols {
		if e.rowCount > oldLen {
			delete(set.cols, colIdx)
			continue
		}
		// An entry that lags (every INSERT leaves one row unindexed) is caught
		// up first, so it is complete and can be patched from just the two
		// affected rows; dropping it instead forced a full rebuild.
		extendConstraintIndex(t, colIdx, e)
		if e.maxValue != nil && e.maxRow == deleteRowID {
			e.maxKnown, e.maxValue = false, nil
		} else if e.maxKnown && deleteRowID != lastRowID && colIdx < len(lastRow) {
			if e.maxRow == lastRowID {
				e.maxRow = deleteRowID
			}
			e.observeMaximum(lastRow[colIdx], deleteRowID)
		}
		if colIdx < len(deletedRow) {
			if oldVal := deletedRow[colIdx]; oldVal != nil {
				removeConstraintIndexBucketEntry(e, oldVal, deleteRowID)
				e.nonIntegerRows -= constraintNonInteger(oldVal)
			}
		}
		if deleteRowID != lastRowID && colIdx < len(lastRow) {
			if newVal := lastRow[colIdx]; newVal != nil {
				removeConstraintIndexBucketEntry(e, newVal, lastRowID)
				e.add(comparableKeyPart(newVal), deleteRowID)
			}
		}
		e.rowCount = oldLen - 1
	}
}

// removeConstraintIndexBucketEntry removes rowIdx from val's bucket in e, if
// present.
func removeConstraintIndexBucketEntry(e *constraintIndexEntry, val any, rowIdx int) {
	e.remove(comparableKeyPart(val), rowIdx)
}

func constraintValueExists(t *storage.Table, colIdx int, val any, excludeRow int) bool {
	idx := getConstraintIndex(t, colIdx)
	return constraintIndexValueExists(idx, val, excludeRow)
}
