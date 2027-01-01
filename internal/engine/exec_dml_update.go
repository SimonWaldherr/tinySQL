// UPDATE, including the fast path for a triggerless update whose predicate and
// assignments can be evaluated straight off the stored row.
package engine

import (
	"context"
	"sort"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func executeUpdate(env ExecEnv, s *Update) (*ResultSet, error) {
	if !planTenantHasForeignKeys(env, s) {
		if rs, ok, err := executeSimpleUpdateFastPath(env, s); ok || err != nil {
			return rs, err
		}
	}
	return executeGeneralUpdate(env, s)
}

// Keep the general executor's row maps and trigger state off the fast path's
// stack frame. A point update need not reserve that state on every call.
func executeGeneralUpdate(env ExecEnv, s *Update) (*ResultSet, error) {
	t := planTable(env.planFor(s))
	if t == nil {
		var err error
		if t, err = env.db.Get(env.tenant, s.Table); err != nil {
			return nil, err
		}
	}
	if err := checkForeignKeysBeforeUpdate(env, t, s); err != nil {
		return nil, err
	}
	sets, err := plannedUpdateSets(env.planFor(s), t, s.Sets)
	if err != nil {
		return nil, err
	}
	n := 0
	mutated := 0
	returningRows := make([]Row, 0)
	tablePrefix := strings.ToLower(s.Table) + "."
	keys := newTableRowKeys(t.Cols, tablePrefix)
	beforeTriggers, afterTriggers := planTriggers(env.planFor(s), env, s.Table, storage.TriggerUpdate)
	hasBefore := len(beforeTriggers) > 0
	hasAfter := len(afterTriggers) > 0
	var beforeRunner, afterRunner *triggerListRunner
	if hasBefore {
		beforeRunner = &triggerListRunner{triggers: beforeTriggers}
	}
	if hasAfter {
		afterRunner = &triggerListRunner{triggers: afterTriggers}
	}
	var direct []returningColumn
	if !hasBefore && !hasAfter && env.triggerRow == nil {
		direct = bindReturningColumns(t, s.Returning)
	}
	needsNewRow := hasAfter || (len(s.Returning) > 0 && direct == nil)
	// The index set cannot change mid-statement, so its sorted name list is
	// computed once here instead of being rebuilt and re-sorted twice per row
	// (once for the before key, once for the after key).
	indexNames := plannedUpdateIndexNames(env.planFor(s), t, sets)
	wal, err := beginWALAuto(env, s.Table)
	if err != nil {
		return nil, err
	}
	values := make([]any, len(sets))
	changedCols := make([]int, 0, len(sets))
	sourceRows := t.Rows
	var candidates []int
	if plan := env.planFor(s); plan != nil && !plan.tenantFK && !hasBefore && !hasAfter && plan.rowIDsFound {
		candidates = plan.rowIDs
	}
	candidateCount := len(sourceRows)
	if candidates != nil {
		candidateCount = len(candidates)
	}
	var compareRow func([]any) (bool, error)
	if candidateCount >= 64 {
		compareRow = bindUpdateComparison(keys, s.Where)
	}
	// A simple assignment reads the current bindings synchronously. When
	// RETURNING owns a separate projection no consumer retains this map.
	var scratch Row
	if direct != nil && candidateCount > 1 && (s.Where == nil || compareRow != nil) {
		reusable := true
		for _, set := range sets {
			if !isSimpleRawExpr(set.expr) {
				reusable = false
				break
			}
		}
		if reusable {
			scratch = make(Row, 2*len(t.Cols))
		}
	}
	validate := hasBefore || hasAfter || updateNeedsValidation(t, sets)
	var arena dmlRowArena
	for candidate := 0; candidate < candidateCount; candidate++ {
		ri := candidate
		if candidates != nil {
			ri = candidates[candidate]
		}
		r := sourceRows[ri]
		if err := checkCtx(env.ctx); err != nil {
			return nil, err
		}
		comparisonBound := compareRow != nil && len(r) >= len(keys.key)
		if comparisonBound {
			match, err := compareRow(r)
			if err != nil {
				return nil, err
			}
			if !match {
				continue
			}
		}
		row := scratch
		if row == nil {
			row = buildTableRow(keys, r)
		} else {
			fillTableRow(row, keys, r)
		}
		ok := true
		if s.Where != nil && !comparisonBound {
			v, err := evalExpr(env, s.Where, row)
			if err != nil {
				return nil, err
			}
			ok = (toTri(v) == tvTrue)
		}
		if ok {
			// r == t.Rows[ri] before any mutation below, so oldRow is
			// identical to row — reuse it instead of rebuilding the same
			// map from the same data.
			oldRow := row
			if hasBefore {
				if err := beforeRunner.fire(env, row, oldRow); err != nil {
					return nil, err
				}
			}
			// changedCols scopes constraint validation below to columns whose
			// value this statement actually altered on this row: an untouched
			// column's existing value was already valid before this UPDATE
			// and nothing else in this loop iteration can have invalidated
			// it, so re-checking it (including, for FOREIGN KEY, a lookup
			// against the referenced table) is redundant. Sorted ascending
			// so that when more than one changed column is in violation, the
			// same one wins as when every column was checked in t.Cols order.
			changedCols = changedCols[:0]
			for i, set := range sets {
				v, err := evalExpr(env, set.expr, row)
				if err != nil {
					return nil, err
				}
				cv, err := coerceColumnValue(v, t.Cols[set.col])
				if err != nil {
					return nil, err
				}
				values[i] = cv
				if !rawEqual(t.Rows[ri][set.col], cv) {
					changedCols = append(changedCols, set.col)
				} else {
					// Equal values may still differ in representation (0.0 and -0.0, an
					// int and a float): keep the stored cell so that a column outside
					// changedCols is bit-identical afterwards, which the column mask
					// recorded for this row promises to derived indexes.
					values[i] = t.Rows[ri][set.col]
				}
			}
			// Assignments are sorted by column, so changedCols is already in
			// schema order. A triggerless no-op still counts as a matched UPDATE,
			// but need not validate, rewrite indexes, dirty the row or enter WAL.
			if len(changedCols) == 0 && !hasBefore && !hasAfter {
				n++
				if direct != nil {
					returningRows = append(returningRows, projectReturningColumns(direct, r))
				} else if len(s.Returning) > 0 {
					returningRows = append(returningRows, row)
				}
				continue
			}
			nextRow := arena.updateRow(t.Rows[ri], candidate, candidateCount, mutated)
			for i, set := range sets {
				nextRow[set.col] = values[i]
			}
			if validate {
				if err := validateRowConstraints(env, t, nextRow, ri, changedCols); err != nil {
					return nil, err
				}
			}
			if len(indexNames) > 0 {
				if err := t.CheckSecondaryIndexConstraints(nextRow, ri); err != nil {
					return nil, err
				}
			}
			patchConstraintIndexRow(t, ri, t.Rows[ri], nextRow)
			before := r
			t.Rows[ri] = nextRow
			// Report the row so the WAL can log it alone instead of the whole
			// table. Triggers below may write here too; anything that adds or
			// removes rows invalidates the list through MarkDirtyFrom.
			// changedCols is exactly the set of cells this replacement altered (every
			// other cell was copied from the old row); an empty set (a trigger-only
			// no-op) becomes mask 0, "unknown", never "nothing changed".
			t.MarkRowUpdatedCols(ri, storage.ColumnMask(changedCols...))
			if len(indexNames) > 0 {
				if err := t.UpdateSecondaryIndexRow(ri, before, nextRow, indexNames); err != nil {
					return nil, err
				}
			}
			if wal.active() {
				if err := wal.logUpdate(env, ri, before, nextRow, t.Cols); err != nil {
					return nil, err
				}
			}
			var newRow Row
			if needsNewRow {
				newRow = buildTableRow(keys, t.Rows[ri])
			}
			if hasAfter {
				if err := afterRunner.fire(env, newRow, oldRow); err != nil {
					return nil, err
				}
			}
			if direct != nil {
				returningRows = append(returningRows, projectReturningColumns(direct, nextRow))
			} else if len(s.Returning) > 0 {
				returningRows = append(returningRows, newRow)
			}
			n++
			mutated++
		}
	}
	if err := wal.commit(); err != nil {
		return nil, err
	}
	// Only a statement that actually replaced a row has changed this table.
	// Bumping the version unconditionally told CollectWALChanges that the
	// table had changed, so an UPDATE whose WHERE matched nothing wrote a
	// full-table WAL record and fsynced it — and invalidated every cache that
	// keys on Version — for a statement that did nothing.
	if mutated > 0 {
		t.Version++
		t.InvalidateStats()
		// The per-row MarkRowUpdated calls above already marked the table
		// non-append. Forcing MarkDirtyFrom(-1) here as well would discard the
		// row list they built and send the whole table to the WAL.
		markDependentMaterializedViewsStale(env, s.Table)
	}
	if direct != nil {
		return &ResultSet{Cols: returningOutputCols(t.Cols, s.Returning), Rows: returningRows}, nil
	}
	if len(s.Returning) > 0 {
		return projectReturningRows(env, t.Cols, s.Returning, returningRows)
	}
	return &ResultSet{Cols: []string{"updated"}, Rows: []Row{{"updated": n}}}, nil
}

// Bind a simple comparison before scanning a general UPDATE, including
// UPDATE RETURNING. Rejected rows then need no Row map. Keep the interpreter's
// comparison and operand order so mixed types and NULLs behave identically.
func bindUpdateComparison(keys tableRowKeys, expr Expr) func([]any) (bool, error) {
	binary, ok := expr.(*Binary)
	if !ok || !isComparisonOp(binary.Op) {
		return nil
	}
	ref, isRef := binary.Left.(*VarRef)
	literal, isLiteral := binary.Right.(*Literal)
	literalFirst := !isRef || !isLiteral
	if literalFirst {
		ref, isRef = binary.Right.(*VarRef)
		literal, isLiteral = binary.Left.(*Literal)
	}
	if !isRef || !isLiteral {
		return nil
	}
	key := ref.Lower
	if key == "" {
		key = strings.ToLower(ref.Name)
	}
	column := -1
	// fillTableRow writes columns in order, so the last matching key wins.
	for i := len(keys.key) - 1; i >= 0; i-- {
		if key == keys.key[i] || key == keys.prefix[i] {
			column = i
			break
		}
	}
	if column < 0 {
		return nil
	}
	op := binary.Op
	return func(row []any) (bool, error) {
		left, right := row[column], literal.Val
		if literalFirst {
			left, right = right, left
		}
		result, err := evalComparisonBinary(op, left, right)
		return toTri(result) == tvTrue, err
	}
}

// rawIndexNames collects a table's secondary index names, unsorted. Callers
// are expected to sort.Strings the result themselves inline, right after
// calling this -- NOT through another wrapper function. This one is small
// enough for the compiler to inline at each call site (`go build -gcflags=-m`
// confirms "can inline rawIndexNames"), so the make+append it contains proves
// non-escaping there and stays stack-allocated, exactly like the map-to-slice
// build indexRowKeys used to do inline on every row before this change. A
// wrapper that also calls sort.Strings itself is NOT small enough to inline,
// which forces its returned slice to escape to heap on every call -- that
// was tried and measured (see the stage 2 commit notes) to cost one extra
// heap allocation per statement versus this split form.
func rawIndexNames(t *storage.Table) []string {
	names := make([]string, 0, len(t.Indexes))
	for name := range t.Indexes {
		names = append(names, name)
	}
	return names
}

func resolveUpdateSets(table *storage.Table, assignments map[string]Expr) ([]simpleUpdateSet, error) {
	sets := make([]simpleUpdateSet, 0, len(assignments))
	for name, expr := range assignments {
		col, err := table.ColIndex(name)
		if err != nil {
			return nil, err
		}
		sets = append(sets, simpleUpdateSet{col: col, expr: expr})
	}
	if len(sets) > 1 {
		sort.Slice(sets, func(i, j int) bool { return sets[i].col < sets[j].col })
	}
	return sets, nil
}

func secondaryIndexNamesForUpdate(table *storage.Table, sets []simpleUpdateSet) []string {
	if len(table.Indexes) == 0 || len(sets) == 0 {
		return nil
	}
	names := make([]string, 0, len(table.Indexes))
	for name, index := range table.Indexes {
		touches := false
		if index.Filter == storage.IndexExpression {
			for _, set := range sets {
				if index.PredicateUses(table, table.Cols[set.col].Name) {
					touches = true
					break
				}
			}
		}
		for _, column := range index.Columns {
			col, err := table.ColIndex(column)
			if err != nil {
				continue
			}
			for _, set := range sets {
				if set.col == col {
					touches = true
					break
				}
			}
			if touches {
				break
			}
		}
		if touches {
			names = append(names, name)
		}
	}
	if len(names) > 1 {
		sort.Strings(names)
	}
	return names
}

func plannedUpdateSets(plan *dmlPlan, table *storage.Table, assignments map[string]Expr) ([]simpleUpdateSet, error) {
	if plan != nil && plan.updateSetsKnown {
		return plan.updateSets, nil
	}
	return resolveUpdateSets(table, assignments)
}

func plannedUpdateIndexNames(plan *dmlPlan, table *storage.Table, sets []simpleUpdateSet) []string {
	if plan != nil && plan.updateSetsKnown {
		return plan.updateIndexNames
	}
	return secondaryIndexNamesForUpdate(table, sets)
}

type simpleUpdatePlan struct {
	table    *storage.Table
	colIndex map[string]int
	where    Expr
	sets     []simpleUpdateSet
	rowIDs   []int
}

type simpleUpdateSet struct {
	col  int
	expr Expr
}

// CHECK can depend on any column. Other constraints only need validation
// if at least one of their columns appears in SET.
func updateNeedsValidation(t *storage.Table, sets []simpleUpdateSet) bool {
	if len(t.CheckConstraints) > 0 {
		return true
	}
	for _, set := range sets {
		col := &t.Cols[set.col]
		if col.NotNull || col.Constraint != storage.NoConstraint {
			return true
		}
	}
	return false
}

func executeSimpleUpdateFastPath(env ExecEnv, s *Update) (*ResultSet, bool, error) {
	if len(s.Returning) > 0 {
		return nil, false, nil
	}
	plan, ok, err := buildSimpleUpdatePlan(env, s)
	if !ok || err != nil {
		return nil, ok, err
	}

	rawPlan := &simpleSelectPlan{table: plan.table, colIndex: plan.colIndex, where: plan.where, filter: buildRawFilter(plan.colIndex, plan.where)}
	bindSimplePlanClock(rawPlan, env)
	updated := 0
	mutated := 0
	values := make([]any, len(plan.sets))
	changedCols := make([]int, 0, len(plan.sets))
	// The index set cannot change mid-statement, so its sorted name list is
	// computed once here instead of being rebuilt and re-sorted twice per row
	// (once for the before key, once for the after key).
	indexNames := plannedUpdateIndexNames(env.planFor(s), plan.table, plan.sets)
	wal, err := beginWALAuto(env, s.Table)
	if err != nil {
		return nil, true, err
	}
	candidateCount := len(plan.table.Rows)
	indexed := plan.rowIDs != nil
	if indexed {
		candidateCount = len(plan.rowIDs)
	}
	// Amortize binding across a scan. Keep evaluators local to this execution
	// and leave small/point updates and the shared DML plan's SET list alone.
	var setValues []rawValueEvaluator
	if candidateCount >= 64 {
		for i, set := range plan.sets {
			switch set.expr.(type) {
			case *Binary, *CaseExpr, *FuncCall, *BetweenExpr, *IsNull:
			default:
				continue
			}
			value := compileRawValue(plan.colIndex, set.expr)
			if value == nil {
				continue
			}
			if setValues == nil {
				setValues = make([]rawValueEvaluator, len(plan.sets))
			}
			setValues[i] = value
		}
	}
	validate := updateNeedsValidation(plan.table, plan.sets)
	arena := dmlRowArena{rowsPerBlock: 1}
	if plan.where == nil {
		arena.rowsPerBlock = min(candidateCount, 64)
	}
	for candidate := 0; candidate < candidateCount; candidate++ {
		ri := candidate
		if indexed {
			ri = plan.rowIDs[candidate]
			if ri < 0 || ri >= len(plan.table.Rows) {
				continue
			}
		}
		raw := plan.table.Rows[ri]
		// Check context cancellation every 64 rows to reduce channel-select overhead.
		if candidate&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		var match bool
		var err error
		if rawPlan.filter != nil {
			match, err = rawPlan.filter(raw)
		} else {
			match, err = evalRawWhere(rawPlan, raw)
		}
		if err != nil {
			return nil, true, err
		}
		if !match {
			continue
		}

		for i, set := range plan.sets {
			var v any
			var err error
			if setValues != nil && setValues[i] != nil {
				v, err = setValues[i](raw)
			} else {
				v, err = evalRawExpr(rawPlan, raw, set.expr)
			}
			if err != nil {
				return nil, true, err
			}
			cv, err := coerceColumnValue(v, plan.table.Cols[set.col])
			if err != nil {
				return nil, true, err
			}
			values[i] = cv
		}
		// See the identical comment in executeUpdate: only columns whose
		// value this row's SET clauses actually changed need re-validating.
		changedCols = changedCols[:0]
		for i, set := range plan.sets {
			if !rawEqual(raw[set.col], values[i]) {
				changedCols = append(changedCols, set.col)
			} else {
				// Keep the stored cell when only its representation differs (see the
				// general path): a column outside changedCols must stay bit-identical.
				values[i] = raw[set.col]
			}
		}
		if len(changedCols) == 0 {
			updated++
			continue
		}
		nextRow := arena.updateRow(raw, candidate, candidateCount, mutated)
		for i, set := range plan.sets {
			nextRow[set.col] = values[i]
		}
		if validate {
			if err := validateRowConstraints(env, plan.table, nextRow, ri, changedCols); err != nil {
				return nil, true, err
			}
		}
		if len(indexNames) > 0 {
			if err := plan.table.CheckSecondaryIndexConstraints(nextRow, ri); err != nil {
				return nil, true, err
			}
		}
		patchConstraintIndexRow(plan.table, ri, plan.table.Rows[ri], nextRow)
		before := raw
		plan.table.Rows[ri] = nextRow
		// changedCols is non-empty here and names every cell nextRow changed.
		plan.table.MarkRowUpdatedCols(ri, storage.ColumnMask(changedCols...))
		if len(indexNames) > 0 {
			if err := plan.table.UpdateSecondaryIndexRow(ri, before, nextRow, indexNames); err != nil {
				return nil, true, err
			}
		}
		if wal.active() {
			if err := wal.logUpdate(env, ri, before, nextRow, plan.table.Cols); err != nil {
				return nil, true, err
			}
		}
		updated++
		mutated++
	}
	if err := wal.commit(); err != nil {
		return nil, true, err
	}

	// See executeUpdate: a statement that matched no row has not changed the
	// table, and saying otherwise costs a full-table WAL record.
	if mutated > 0 {
		plan.table.Version++
		plan.table.InvalidateStats()
		markDependentMaterializedViewsStale(env, s.Table)
	}
	return &ResultSet{Cols: []string{"updated"}, Rows: []Row{{"updated": updated}}}, true, nil
}

func buildSimpleUpdatePlan(env ExecEnv, s *Update) (*simpleUpdatePlan, bool, error) {
	if env.triggerRow != nil {
		return nil, false, nil
	}
	stmtPlan := env.planFor(s)
	before, after := planTriggers(stmtPlan, env, s.Table, storage.TriggerUpdate)
	if len(before) > 0 || len(after) > 0 {
		return nil, false, nil
	}
	if !isSimpleRawPredicate(s.Where) {
		return nil, false, nil
	}

	table := planTable(stmtPlan)
	if table == nil {
		var err error
		if table, err = env.db.Get(env.tenant, s.Table); err != nil {
			return nil, true, err
		}
	}
	// newDMLPlan resolved the column index and the candidate seek already, to
	// decide this statement's rollback snapshot shape; both are pure functions
	// of state that cannot have changed since.
	colIndex := planColumnIndex(stmtPlan)
	if colIndex == nil {
		colIndex = simpleColumnIndex(table, s.Table)
	}
	sets, err := plannedUpdateSets(stmtPlan, table, s.Sets)
	if err != nil {
		return nil, true, err
	}
	for _, set := range sets {
		if !isSimpleRawExpr(set.expr) {
			return nil, false, nil
		}
	}
	var rowIDs []int
	if candidates, found := planConstraintRows(stmtPlan, func() ([]int, bool) {
		return selectUpdateRows(env.ctx, table, colIndex, s.Where)
	}); found {
		rowIDs = candidates
	}
	return &simpleUpdatePlan{
		table:    table,
		colIndex: colIndex,
		where:    s.Where,
		sets:     sets,
		rowIDs:   rowIDs,
	}, true, nil
}

// UPDATE must own its candidate list: changing an indexed column can remove
// row IDs from the very index run being traversed. Preserve table order
// for RETURNING and constraint-error precedence.
func selectUpdateRows(ctx context.Context, table *storage.Table, columns map[string]int, where Expr) ([]int, bool) {
	if in, ok := where.(*InExpr); ok {
		return selectUpdateInRows(ctx, table, columns, in)
	}
	if rows, _, _, err := selectConstraintIndex(ctx, table, columns, where, nil); err == nil && rows != nil {
		return rows, true
	}
	index, values, _ := selectSecondaryIndex(table, columns, where)
	if index == nil {
		return nil, false
	}
	var rows []int
	var err error
	if len(values) == len(index.Columns) {
		rows, err = table.LookupSecondaryIndexPoint(index, values)
		rows = append([]int{}, rows...)
	} else {
		rows, err = table.LookupSecondaryIndexPrefix(index, values)
		if rows == nil {
			rows = []int{}
		}
	}
	if err != nil {
		// A failed optional seek must retain the scan path's behavior.
		return nil, false
	}
	return rows, true
}

// The general UPDATE executor compares more value types than the index
// encodes. Restrict its candidate set to homogeneous integer or text keys.
func selectUpdateInRows(ctx context.Context, table *storage.Table, columns map[string]int, in *InExpr) ([]int, bool) {
	pos, found := dmlColumn(table, columns, in.Expr)
	if !found || in.Negate || in.Subquery {
		return nil, false
	}
	col := table.Cols[pos]
	text := dmlTextColumn(col)
	integer := col.Type == storage.IntType || col.Type == storage.Int64Type
	if col.StrictJSON || (!text && !integer) {
		return nil, false
	}
	for _, item := range in.Values {
		lit, ok := item.(*Literal)
		if !ok {
			return nil, false
		}
		if lit.Val == nil {
			continue
		}
		_, str := lit.Val.(string)
		if (text && !str) || (!text && !isIntegerSQLValue(lit.Val)) {
			return nil, false
		}
	}
	rows, used, err := selectLiteralIndexRows(ctx, table, pos, in.Values)
	if !used || err != nil {
		return nil, false
	}
	if !text {
		// SQLite affinity allows a mixture of storage classes. Reuse the
		// constraint index's incremental count when it supplied the keys.
		if index := currentConstraintIndex(table, pos); index != nil {
			if index.nonIntegerRows != 0 {
				return nil, false
			}
		} else {
			order := cachedIntegerOrder(table, pos)
			if (!order.current(table) || order.kind == integerOrderUnsorted) && !numericColumnIsIntegerOrNull(table, pos) {
				return nil, false
			}
		}
	}
	return rows, true
}
