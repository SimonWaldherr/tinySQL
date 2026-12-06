package engine

import "github.com/SimonWaldherr/tinySQL/internal/storage"

type integerOrderKind uint8

const minPhysicalOrderRows = 1024

const (
	integerOrderUnsorted integerOrderKind = iota
	integerOrderAscending
	integerOrderStrict
)

type integerOrderProof struct {
	column, version, structVersion, rows int
	last                                 int64
	kind                                 integerOrderKind
}

// The statement's content lock protects the rows. The derived-state lock
// protects the proof, and statement rollback drops it with other derived
// state. If only rows were appended, validate the suffix against the last key.
func physicalIntegerOrder(env ExecEnv, table *storage.Table, column int) (integerOrderKind, error) {
	if err := checkCtx(env.ctx); err != nil {
		return integerOrderUnsorted, err
	}
	var previous integerOrderProof
	table.DerivedLock()
	if set := constraintIndexSetOf(table, false); set != nil && set.integerOrder != nil {
		previous = *set.integerOrder
	}
	table.DerivedUnlock()
	rows := table.Rows
	proof := integerOrderProof{column: column, version: table.Version, structVersion: table.StructVersion(), rows: len(rows), kind: integerOrderStrict}
	start := 0
	if previous.rows > 0 && previous.column == column && previous.structVersion == proof.structVersion {
		if previous.rows == len(rows) && previous.version == proof.version {
			return previous.kind, nil
		}
		if previous.rows < len(rows) {
			if previous.kind == integerOrderUnsorted {
				return integerOrderUnsorted, nil
			}
			start, proof.last, proof.kind = previous.rows, previous.last, previous.kind
		}
	}
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "VERIFY ORDER", "physical integer order")
		defer phase.finish(-1)
	}
	i := start
	for ; i < len(rows); i++ {
		if i > start && i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return integerOrderUnsorted, err
			}
		}
		row := rows[i]
		if column >= len(row) {
			proof.kind = integerOrderUnsorted
			i++
			break
		}
		value, ok := integerOperand(row[column])
		if !ok || (i != 0 && value < proof.last) {
			proof.kind = integerOrderUnsorted
			i++
			break
		}
		if i != 0 && value == proof.last {
			proof.kind = integerOrderAscending
		}
		proof.last = value
	}
	phase.finish(int64(i - start))
	table.DerivedLock()
	set := constraintIndexSetOf(table, true)
	if set.integerOrder == nil {
		set.integerOrder = new(integerOrderProof)
	}
	*set.integerOrder = proof
	table.DerivedUnlock()
	return proof.kind, nil
}

// A verified order makes a deep OFFSET a slice boundary. Reverse traversal
// requires strict order so equal keys keep their original encounter order.
func executePhysicalIntegerPage(env ExecEnv, plan *simpleSelectPlan, rows [][]any, out *ColumnarResultSet) (*ResultSet, bool, error) {
	if len(rows) < minPhysicalOrderRows || plan.rows != nil || plan.rowIDs != nil || plan.where != nil ||
		(plan.limit != nil && *plan.limit < 0) {
		return nil, false, nil
	}
	column, ok := simpleTypedOrderColumn(plan)
	if !ok || column < 0 || column >= len(plan.table.Cols) {
		return nil, false, nil
	}
	switch plan.table.Cols[column].Type {
	case storage.IntType, storage.Int64Type:
	default:
		return nil, false, nil
	}
	order, err := physicalIntegerOrder(env, plan.table, column)
	if err != nil {
		return nil, true, err
	}
	desc := plan.orderBy[0].Desc
	if order == integerOrderUnsorted || (desc && order != integerOrderStrict) {
		return nil, false, nil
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
