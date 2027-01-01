package engine

import (
	"bytes"
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type conflictTarget struct {
	constraintCol int // column-level PRIMARY KEY or UNIQUE target, or -1
	colIndices    []int
	secIndex      *storage.SecondaryIndex
}

type preparedOnConflict struct {
	next           *preparedOnConflict
	clause         *OnConflictClause
	target         conflictTarget
	assignments    []upsertAssign
	changedCols    []int
	directExcluded bool
	singleCount    uint8
	excludedKeys   []string
	evalRow        Row
	pointRow       [1]int
	singleAssign   [1]upsertAssign
	singleChange   [1]int
}

type upsertAssign struct {
	colIdx      int
	expr        Expr
	excludedCol int // used only when every assignment is a direct excluded reference
}

func prepareInsertOnConflict(env ExecEnv, s *Insert, t *storage.Table, compactUpsert bool) (*preparedOnConflict, *triggerListRunner, *triggerListRunner, error) {
	if s.OnConflict == nil {
		return nil, nil, nil, nil
	}
	// Resolve every target before the first write, even if an earlier clause
	// will catch all conflicts for the current batch.
	prep := new(preparedOnConflict)
	current := prep
	for clause := s.OnConflict; clause != nil; clause = clause.Next {
		if err := current.prepare(t, clause); err != nil {
			return nil, nil, nil, err
		}
		if clause.Next != nil {
			current.next = &preparedOnConflict{}
			current = current.next
		}
	}
	if !s.OnConflict.canUpdate() || compactUpsert {
		return prep, nil, nil, nil
	}
	var beforeUpdateRunner, afterUpdateRunner *triggerListRunner
	bu, au := planTriggers(nil, env, s.Table, storage.TriggerUpdate)
	if len(bu) > 0 {
		beforeUpdateRunner = &triggerListRunner{triggers: bu}
	}
	if len(au) > 0 {
		afterUpdateRunner = &triggerListRunner{triggers: au}
	}
	return prep, beforeUpdateRunner, afterUpdateRunner, nil
}

func (prep *preparedOnConflict) prepare(t *storage.Table, oc *OnConflictClause) error {
	target, err := resolveConflictTarget(t, oc.TargetCols, oc.TargetFilter, oc.TargetPredicate)
	if err != nil {
		return err
	}
	prep.clause = oc
	prep.target = target
	if !oc.DoNothing {
		prep.directExcluded = oc.Where == nil
		if n := len(oc.DoUpdate); n <= len(prep.singleAssign) {
			prep.singleCount = uint8(n)
		} else {
			prep.assignments = make([]upsertAssign, n)
			prep.changedCols = make([]int, n)
		}
		assigns, changedCols := prep.assignmentColumns()
		i := 0
		for colName, expr := range oc.DoUpdate {
			colIdx, err := t.ColIndex(colName)
			if err != nil {
				return fmt.Errorf("column %q does not exist in table %q", colName, t.Name)
			}
			assign := upsertAssign{colIdx: colIdx, expr: expr}
			if prep.directExcluded {
				assign.excludedCol, prep.directExcluded = upsertExcludedColumn(t, expr)
			}
			assigns[i] = assign
			i++
		}
		slices.SortFunc(assigns, func(a, b upsertAssign) int {
			return cmp.Compare(a.colIdx, b.colIdx)
		})
		for i, a := range assigns {
			changedCols[i] = a.colIdx
		}
	}
	return nil
}

// Borrow inline storage without storing a slice back into the plan. The
// ordinary single-column plan can then stay on the INSERT caller's stack.
func (prep *preparedOnConflict) assignmentColumns() ([]upsertAssign, []int) {
	if prep.assignments != nil {
		return prep.assignments, prep.changedCols
	}
	n := prep.singleCount
	return prep.singleAssign[:n], prep.singleChange[:n]
}

func upsertExcludedColumn(t *storage.Table, expr Expr) (int, bool) {
	ref, ok := expr.(*VarRef)
	if !ok || ref == nil {
		return 0, false
	}
	name := ref.Lower
	if name == "" {
		name = strings.ToLower(ref.Name)
	}
	column, ok := strings.CutPrefix(name, "excluded.")
	if !ok {
		return 0, false
	}
	pos, err := t.ColIndex(column)
	// Match the exact key evalVarRef would look up. A missing column must
	// reach ordinary evaluation, which reports its error only on conflict.
	return pos, err == nil && column == strings.ToLower(t.Cols[pos].Name)
}

func resolveConflictTarget(t *storage.Table, targetCols []string, filter storage.IndexFilter, predicate string) (conflictTarget, error) {
	if len(targetCols) == 0 {
		return conflictTarget{constraintCol: -1}, nil
	}
	if filter == storage.IndexAll && len(targetCols) == 1 {
		colIdx, err := t.ColIndex(targetCols[0])
		if err != nil {
			return conflictTarget{}, fmt.Errorf("ON CONFLICT column %q does not exist in table %q", targetCols[0], t.Name)
		}
		c := t.Cols[colIdx].Constraint
		if c == storage.PrimaryKey || c == storage.Unique {
			return conflictTarget{constraintCol: colIdx}, nil
		}
	}
	// Match against a unique secondary index on the exact target columns (in order).
	for _, idx := range t.Indexes {
		if idx == nil || idx.Filter != filter || !idx.Unique || len(idx.Columns) != len(targetCols) {
			continue
		}
		match := true
		for i, col := range idx.Columns {
			if !strings.EqualFold(col, targetCols[i]) {
				match = false
				break
			}
		}
		if match && sameIndexPredicate(idx.Predicate, predicate) {
			colIndices := make([]int, len(idx.Columns))
			for i, col := range idx.Columns {
				pos, err := t.ColIndex(col)
				if err != nil {
					return conflictTarget{}, err
				}
				colIndices[i] = pos
			}
			return conflictTarget{constraintCol: -1, colIndices: colIndices, secIndex: idx}, nil
		}
	}
	return conflictTarget{}, fmt.Errorf("ON CONFLICT target (%s) does not match any PRIMARY KEY or UNIQUE constraint", strings.Join(targetCols, ", "))
}

// Choose one action per proposed row. A false UPDATE WHERE condition is
// still a match, so later targets must never run for that row.
func (p *preparedOnConflict) firstConflict(t *storage.Table, row []any, compactUpsert bool) (*preparedOnConflict, int, error) {
	for ; p != nil; p = p.next {
		if len(p.clause.TargetCols) == 0 && p.clause.DoNothing {
			if insertConflictsUniqueConstraint(t, row) {
				return p, -1, nil
			}
			break
		}
		id, found, err := p.findConflictRow(t, row, compactUpsert)
		if err != nil || found {
			return p, id, err
		}
	}
	return nil, -1, nil
}

func (p *preparedOnConflict) findConflictRow(t *storage.Table, row []any, compactUpsert bool) (int, bool, error) {
	if p == nil {
		return -1, false, nil
	}
	if p.target.secIndex != nil {
		idx := p.target.secIndex
		if idx.Filter == storage.IndexExpression {
			if ok, err := idx.MatchesPredicate(t, row); err != nil || !ok {
				return -1, false, err
			}
		}
		keyVals := make([]any, len(idx.Columns))
		for i, pos := range p.target.colIndices {
			if pos < 0 || pos >= len(row) || isNull(row[pos]) {
				return -1, false, nil // SQL NULLs never conflict in UNIQUE indexes
			}
			if i == 0 && idx.Filter != storage.IndexExpression && !idx.Filter.Includes(row[pos]) {
				return -1, false, nil
			}
			keyVals[i] = row[pos]
		}
		rows, err := t.LookupSecondaryIndexPoint(idx, keyVals)
		if err != nil {
			return -1, false, err
		}
		if len(rows) > 0 {
			return rows[0], true, nil
		}
		return -1, false, nil
	}
	if colIdx := p.target.constraintCol; colIdx >= 0 {
		if colIdx >= len(row) || isNull(row[colIdx]) {
			return -1, false, nil
		}
		if compactUpsert && !t.HasDerivedState() {
			if rowID, ok := coldProfileConflictRow(t, colIdx, row[colIdx]); ok {
				return rowID, true, nil
			}
		}
		rows := lookupConstraintIndexRowsInto(getConstraintIndex(t, colIdx), row[colIdx], p.pointRow[:0])
		if len(rows) > 0 {
			return rows[0], true, nil
		}
		return -1, false, nil
	}
	return -1, false, nil
}

// coldProfileConflictRow can prove an existing primary-key hit from the same
// persisted index used by key-value point reads. A miss or stale posting
// leaves the ordinary constraint lookup responsible for finding a conflict.
func coldProfileConflictRow(t *storage.Table, colIdx int, value any) (int, bool) {
	idx := t.Indexes[specializedPrimaryIndex]
	if idx == nil || !idx.Unique || len(idx.Columns) != 1 || t.Cols[colIdx].Constraint != storage.PrimaryKey {
		return -1, false
	}
	col := t.Cols[colIdx]
	key, ok := value.(string)
	if !ok || col.Type != storage.TextType || col.Affinity != storage.AffinityDefault {
		return -1, false
	}
	if pos, err := t.ColIndex(idx.Columns[0]); err != nil || pos != colIdx {
		return -1, false
	}
	rows := t.LookupColdSecondaryIndexPoint(idx, []any{value})
	if len(rows) != 1 || rows[0] < 0 || rows[0] >= len(t.Rows) {
		return -1, false
	}
	rowID := rows[0]
	row := t.Rows[rowID]
	if colIdx >= len(row) {
		return -1, false
	}
	stored, ok := row[colIdx].(string)
	return rowID, ok && stored == key
}

func upsertTouchesSecondaryIndex(t *storage.Table, changedCols []int) bool {
	for _, index := range t.Indexes {
		if index == nil || len(index.Columns) == 0 {
			return true
		}
		if index.Filter == storage.IndexExpression {
			for _, col := range changedCols {
				if index.PredicateUses(t, t.Cols[col].Name) {
					return true
				}
			}
		}
		for _, column := range index.Columns {
			col, err := t.ColIndex(column)
			if err != nil || slices.Contains(changedCols, col) {
				return true
			}
		}
	}
	return false
}

func applyOnConflictUpdate(
	env ExecEnv,
	s *Insert,
	t *storage.Table,
	conflictRowID int,
	proposedRow []any,
	prep *preparedOnConflict,
	keys tableRowKeys,
	indexNames []string,
	wal *walAuto,
	fks *fkTargetCache,
	beforeUpdateRunner, afterUpdateRunner *triggerListRunner,
) (bool, Row, error) {
	before := t.Rows[conflictRowID]
	// WHERE and SET consume the bindings synchronously. RETURNING and triggers
	// get their own row maps below.
	if !prep.directExcluded {
		if prep.evalRow == nil {
			prep.evalRow = make(Row, len(keys.key)*3)
			prep.excludedKeys = make([]string, len(keys.key))
			for i, name := range keys.key {
				prep.excludedKeys[i] = "excluded." + name
			}
		}
		fillTableRow(prep.evalRow, keys, before)
		for i, key := range prep.excludedKeys {
			prep.evalRow[key] = proposedRow[i]
		}
	}
	if prep.clause.Where != nil {
		v, err := evalExpr(env, prep.clause.Where, prep.evalRow)
		if err != nil {
			return false, nil, err
		}
		if toTri(v) != tvTrue {
			return false, nil, nil
		}
	}
	assignments, changedCols := prep.assignmentColumns()
	plan := env.planFor(s)
	compactUpsert := plan != nil && plan.singleUpsertSnapshot != nil
	var nextRow []any
	if compactUpsert && prep.directExcluded &&
		len(assignments) == 1 && assignments[0].colIdx == assignments[0].excludedCol && len(before) == len(t.Cols) {
		// The conflict consumes this private VALUES row. Preserve its sole
		// assignment source and fill the untouched cells from the old row.
		col := assignments[0].colIdx
		nextRow = proposedRow
		copy(nextRow[:col], before[:col])
		copy(nextRow[col+1:], before[col+1:])
	} else {
		nextRow = make([]any, len(t.Cols))
		copy(nextRow, before)
	}
	for _, a := range assignments {
		column := t.Cols[a.colIdx]
		var v any
		if prep.directExcluded {
			v = proposedRow[a.excludedCol]
			if a.excludedCol == a.colIdx && s.stagedRows == nil && (isNativeBlobColumn(column) || column.StrictJSON) {
				// The proposed row already owns the validated BLOB or decoded
				// document. Assigning it to the same column needs no conversion.
				nextRow[a.colIdx] = v
				continue
			}
		} else {
			var err error
			v, err = evalExpr(env, a.expr, prep.evalRow)
			if err != nil {
				return false, nil, err
			}
		}
		cv, err := coerceColumnValue(v, column)
		if err != nil {
			return false, nil, fmt.Errorf("column %q: %w", column.Name, err)
		}
		nextRow[a.colIdx] = cv
	}
	if err := validateRowConstraintsWith(env, t, nextRow, conflictRowID, changedCols, fks); err != nil {
		return false, nil, err
	}
	// The compact snapshot guarantees that this is a single-row UPSERT with
	// no trigger or foreign-key writes. A full-width row also copies every
	// cell outside SET unchanged, so its existing index keys remain valid.
	updateIndexes := !compactUpsert ||
		len(before) != len(nextRow) || upsertTouchesSecondaryIndex(t, changedCols)
	if updateIndexes {
		if err := t.CheckSecondaryIndexConstraints(nextRow, conflictRowID); err != nil {
			return false, nil, err
		}
	}
	// A matched row still counts for RETURNING and RowsAffected. Only skip
	// storage when the statement cannot fire triggers, cascade, or advance
	// a sequence. Run all validation above even for an identical assignment.
	// A transaction shadow also needs its write set for conflict detection.
	if compactUpsert && !env.db.IsShadow() && t.AutoIncrementIndex() < 0 && unchangedAssignments(before, nextRow, changedCols) {
		plan.unchangedUpsert = true
		if len(s.Returning) != 0 {
			return true, buildTableRow(keys, before), nil
		}
		return true, nil, nil
	}
	var oldRowMap, newRowMap Row
	if beforeUpdateRunner != nil || afterUpdateRunner != nil {
		oldRowMap = buildTableRow(keys, before)
	}
	if oldRowMap != nil || len(s.Returning) > 0 {
		newRowMap = buildTableRow(keys, nextRow)
	}
	if beforeUpdateRunner != nil {
		if err := beforeUpdateRunner.fire(env, newRowMap, oldRowMap); err != nil {
			return false, nil, err
		}
	}
	if compactUpsert {
		plan.singleUpsertSnapshot.RecordUpsertRow(conflictRowID)
	}
	t.Rows[conflictRowID] = nextRow
	t.MarkRowUpdated(conflictRowID)
	patchConstraintIndexRow(t, conflictRowID, before, nextRow)
	if updateIndexes {
		if compactUpsert {
			indexNames = rawIndexNames(t)
			slices.Sort(indexNames)
		}
		if len(indexNames) != 0 {
			if err := t.UpdateSecondaryIndexRow(conflictRowID, before, nextRow, indexNames); err != nil {
				return false, nil, err
			}
		}
	}
	if err := wal.logUpdate(env, conflictRowID, before, nextRow, t.Cols); err != nil {
		return false, nil, err
	}
	// Install and log the parent first. A self-referencing cascade may
	// update another column in this very row; its write must survive both
	// this assignment and WAL replay.
	if planTenantHasForeignKeys(env, s) {
		for _, col := range changedCols {
			if isNull(before[col]) || rawEqual(before[col], nextRow[col]) {
				continue
			}
			changes := map[any]fkChange{comparableKeyPart(before[col]): {newVal: nextRow[col]}}
			if err := fkOnUpdateCheckColumn(env, t, col, changes); err != nil {
				return false, nil, err
			}
		}
	}
	if afterUpdateRunner != nil {
		if err := afterUpdateRunner.fire(env, newRowMap, oldRowMap); err != nil {
			return false, nil, err
		}
	}
	if len(s.Returning) > 0 {
		return true, newRowMap, nil
	}
	return true, nil, nil
}

// SQL equality can coerce types or ignore differences in representation.
// Unknown types take the normal write path.
func unchangedAssignments(before, after []any, columns []int) bool {
	if len(before) != len(after) {
		return false
	}
	for _, col := range columns {
		switch v := before[col].(type) {
		case nil, int, int64, string, bool:
			if before[col] != after[col] {
				return false
			}
		case float64:
			w, ok := after[col].(float64)
			if !ok || math.Float64bits(v) != math.Float64bits(w) {
				return false
			}
		case []byte:
			w, ok := after[col].([]byte)
			if !ok || (v == nil) != (w == nil) || !bytes.Equal(v, w) {
				return false
			}
		default:
			return false
		}
	}
	return true
}
