package engine

import "context"

const joinProjectionBlockRows = 1024

type columnarJoinMatch struct {
	left, right uint32
}

// For a probe with at most one match per left row, collect compact positions
// in encounter order and allocate the result columns at the exact row count.
// Blocks grow with the number of matches, including for sparse joins.
func projectColumnarJoinMatches(ctx context.Context, leftRows [][]any, plan *simpleJoinPlan, rightByKey *simpleJoinRightIndex, columns *ColumnarResultSet) error {
	var blocks [][]columnarJoinMatch
	var block []columnarJoinMatch
	count := 0
	for i, left := range leftRows {
		if i&63 == 0 {
			if err := checkCtx(ctx); err != nil {
				return err
			}
		}
		key := left[plan.leftKey]
		if key == nil {
			continue
		}
		right := rightByKey.lookup(comparableKeyPart(key))
		if right == 0 {
			continue
		}
		if len(block) == cap(block) {
			if len(block) != 0 {
				blocks = append(blocks, block)
			}
			capacity := min(max(count, 64), joinProjectionBlockRows, len(leftRows)-i)
			block = make([]columnarJoinMatch, 0, capacity)
		}
		block = append(block, columnarJoinMatch{left: uint32(i), right: uint32(right - 1)})
		count++
	}
	if len(block) != 0 {
		blocks = append(blocks, block)
	}
	*columns = newColumnarResult(plan.outputCols, count)
	for _, block := range blocks {
		for i, match := range block {
			if i&63 == 0 {
				if err := checkCtx(ctx); err != nil {
					return err
				}
			}
			raw := [2][]any{leftRows[match.left], rightByKey.rows[match.right]}
			appendDirectJoinColumns(plan.projs, raw, columns)
		}
	}
	columns.RowCount = count
	return nil
}
