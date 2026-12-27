package engine

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type integerOrderKind uint8

const minPhysicalOrderRows = 1024

const (
	integerOrderUnsorted integerOrderKind = iota
	integerOrderAscending
	integerOrderStrict
)

type integerOrderProof struct {
	version, structVersion, rows int
	kind                         integerOrderKind
}

// A range on a second column must not evict an expensive proof for the
// first. Store one fixed-size entry per integer column used for ordering.
func cachedIntegerOrder(table *storage.Table, column int) integerOrderProof {
	table.DerivedLock()
	defer table.DerivedUnlock()
	if set := constraintIndexSetOf(table, false); set != nil {
		return set.integerOrder[column]
	}
	return integerOrderProof{}
}

func (proof integerOrderProof) current(table *storage.Table) bool {
	return proof.rows == len(table.Rows) && proof.version == table.Version && proof.structVersion == table.StructVersion()
}

// The statement's content lock protects the rows. The derived-state lock
// protects the proof, and statement rollback drops it with other derived
// state. The storage change log identifies which comparisons need rechecking.
func physicalIntegerOrder(env ExecEnv, table *storage.Table, column int) (integerOrderKind, error) {
	if column < 0 || column >= len(table.Cols) {
		return integerOrderUnsorted, nil
	}
	switch table.Cols[column].Type {
	case storage.IntType, storage.Int64Type:
	default:
		return integerOrderUnsorted, nil
	}
	if err := checkCtx(env.ctx); err != nil {
		return integerOrderUnsorted, err
	}
	previous := cachedIntegerOrder(table, column)
	if previous.current(table) {
		return previous.kind, nil
	}
	rows := table.Rows
	proof := integerOrderProof{version: table.Version, structVersion: table.StructVersion(), rows: len(rows), kind: integerOrderStrict}
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "VERIFY ORDER", "physical integer order")
		defer phase.finish(-1)
	}
	checked, err := proof.verify(env.ctx, table, column, previous)
	if err != nil {
		return integerOrderUnsorted, err
	}
	phase.finish(int64(checked))
	table.DerivedLock()
	set := constraintIndexSetOf(table, true)
	if set.integerOrder == nil {
		set.integerOrder = make(map[int]integerOrderProof)
	}
	set.integerOrder[column] = proof
	table.DerivedUnlock()
	return proof.kind, nil
}

func (proof *integerOrderProof) verify(ctx context.Context, table *storage.Table, column int, previous integerOrderProof) (int, error) {
	rows := table.Rows
	if previous.rows == 0 || (previous.structVersion == proof.structVersion && previous.rows >= len(rows)) {
		return proof.verifyRun(ctx, rows, column)
	}
	changes, ok := table.ChangesSince(previous.structVersion, previous.rows, storage.ColumnBit(column))
	// Editing or deleting a tied or disordered pair can restore strict order.
	// Only a previously strict run can account for all new ties locally.
	if !ok || (previous.kind != integerOrderStrict && (len(changes.Dead) != 0 || len(changes.Updated) != 0)) {
		return proof.verifyRun(ctx, rows, column)
	}
	proof.kind = previous.kind
	if proof.kind == integerOrderUnsorted {
		return 0, nil
	}

	// Removing rows preserves strict order among survivors. Check both
	// neighbours of each changed key in the final row coordinates.
	checked := 0
	for i, original := range changes.Updated {
		if i&63 == 0 {
			if err := checkCtx(ctx); err != nil {
				return checked, err
			}
		}
		pos := changes.NewPosition(original)
		n, err := proof.verifyRun(ctx, rows[max(0, pos-1):min(pos+2, changes.Survivors)], column)
		checked += n
		if err != nil || proof.kind == integerOrderUnsorted {
			return checked, err
		}
	}
	if changes.Survivors < len(rows) {
		// Include the boundary key, which may itself have been updated.
		n, err := proof.verifyRun(ctx, rows[max(0, changes.Survivors-1):], column)
		return checked + n, err
	}
	return checked, nil
}

func (proof *integerOrderProof) verifyRun(ctx context.Context, rows [][]any, column int) (int, error) {
	var last int64
	for i, row := range rows {
		if i > 0 && i&63 == 0 {
			if err := checkCtx(ctx); err != nil {
				return i, err
			}
		}
		if column >= len(row) {
			proof.kind = integerOrderUnsorted
			return i + 1, nil
		}
		value, ok := integerOperand(row[column])
		if !ok || (i != 0 && value < last) {
			proof.kind = integerOrderUnsorted
			return i + 1, nil
		}
		if i != 0 && value == last {
			proof.kind = integerOrderAscending
		}
		last = value
	}
	return len(rows), nil
}

// A full scan can be restricted to a contiguous slice when the entire
// predicate is an integer range. Keep existing index choices and avoid
// validating a whole table for a scan that can stop at an early LIMIT.
// The returned column is -1 unless the range covers the complete filter.
func narrowIntegerRange(env ExecEnv, plan *simpleSelectPlan, verify bool) (int, error) {
	if plan.where == nil || plan.rowIDs != nil || plan.rows != nil ||
		len(plan.table.Rows) < minPhysicalOrderRows {
		return -1, nil
	}
	bounds, ok := bindIntegerBounds(plan.where, plan.colIndex)
	if !ok {
		return -1, nil
	}
	if verify && plan.limit == nil {
		order, err := physicalIntegerOrder(env, plan.table, bounds.column)
		if err != nil || order == integerOrderUnsorted {
			return -1, err
		}
	} else {
		// Streams and limited scans should be able to yield the first
		// result before the entire column has been inspected.
		proof := cachedIntegerOrder(plan.table, bounds.column)
		if !proof.current(plan.table) || proof.kind == integerOrderUnsorted {
			return -1, nil
		}
	}
	plan.rows = bounds.slice(plan.table.Rows)
	plan.filterFullyCovered = true
	return bounds.column, nil
}

// A verified order makes a deep OFFSET a slice boundary. Reverse traversal
// requires strict order so equal keys keep their original encounter order.
func executePhysicalIntegerPage(env ExecEnv, plan *simpleSelectPlan, rows [][]any, out *ColumnarResultSet) (*ResultSet, bool, error) {
	if len(rows) < minPhysicalOrderRows || plan.rows != nil || plan.rowIDs != nil ||
		(plan.limit != nil && *plan.limit < 0) {
		return nil, false, nil
	}
	column, ok := simpleTypedOrderColumn(plan)
	if !ok {
		return nil, false, nil
	}
	var bounds integerBounds
	if plan.where != nil {
		bounds, ok = bindIntegerBounds(plan.where, plan.colIndex)
		if !ok || bounds.column != column {
			return nil, false, nil
		}
	}
	order, err := physicalIntegerOrder(env, plan.table, column)
	if err != nil {
		return nil, true, err
	}
	desc := plan.orderBy[0].Desc
	if order == integerOrderUnsorted || (desc && order != integerOrderStrict) {
		return nil, false, nil
	}
	if plan.where != nil {
		rows = bounds.slice(rows)
	}
	start := 0
	if plan.offset != nil {
		start = min(max(*plan.offset, 0), len(rows))
	}
	end := boundedLimitRows(plan.limit, plan.offset, len(rows))
	first, step := start, 1
	if desc {
		first, step = len(rows)-1-start, -1
	}
	return projectSequentialRawPage(env, plan, rows, out, first, step, end-start, "physical integer order")
}
