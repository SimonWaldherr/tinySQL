package engine

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// A loaded table may have no constraint hash yet. For a strict integer key
// the order proof supports point lookups without retaining a map of every ID.
// Prefer a maintained hash and keep its multi-bucket semantics for ties.
func integerKeyIndex(ctx context.Context, table *storage.Table, column int) (hash *constraintIndexEntry, ordered bool, err error) {
	if len(table.Rows) >= minPhysicalOrderRows {
		if hash := currentConstraintIndex(table, column); hash != nil {
			return hash, false, nil
		}
		order, err := physicalIntegerOrder(ExecEnv{ctx: ctx}, table, column)
		if err != nil || order == integerOrderStrict {
			return nil, order == integerOrderStrict, err
		}
	}
	return getConstraintIndex(table, column), false, nil
}

// The caller has verified strict integer order. SQL equality accepts both
// integer representations. A hash join additionally checks the key type.
func orderedIntegerPosition(rows [][]any, column int, key int64) (int, bool) {
	pos := firstIntegerAtLeast(rows, column, key)
	if pos == len(rows) {
		return 0, false
	}
	value, _ := integerOperand(rows[pos][column])
	return pos, value == key
}
