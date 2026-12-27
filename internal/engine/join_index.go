package engine

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// indexedJoinRows narrows one input of an inner join. Only a conjunct can
// restrict the whole input. The side filter still runs on every candidate.
// Row positions belong to this execution, even when the join plan is cached.
func indexedJoinRows(ctx context.Context, table *storage.Table, columns map[string]int, where Expr) ([][]any, bool, error) {
	var ids []int
	var used bool
	var err error
	switch term := where.(type) {
	case *Binary:
		switch term.Op {
		case "AND":
			rows, used, err := indexedJoinRows(ctx, table, columns, term.Left)
			if used || err != nil {
				return rows, used, err
			}
			return indexedJoinRows(ctx, table, columns, term.Right)
		case "=":
			if pos, _, ok := literalEqualityTerm(term, columns); ok {
				literal := term.Right
				if _, ok := literal.(*Literal); !ok {
					literal = term.Left
				}
				ids, used, err = selectLiteralIndexRows(ctx, table, pos, []Expr{literal})
			}
		}
	case *InExpr:
		ids, used, err = selectInIndexRows(ctx, table, columns, term)
	}
	if !used || err != nil {
		return nil, false, err
	}
	rows := make([][]any, len(ids))
	for i, id := range ids {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, false, err
			}
		}
		rows[i] = table.Rows[id]
	}
	return rows, true, nil
}

// Keep bound values and sliced rows local to one execution. Projection
// and grouping use the same probe order, including for duplicate matches.
type joinProbe struct {
	rows      [][]any
	filter    func([]any) (bool, error)
	bounds    integerBounds
	useBounds bool
}

func (probe *joinProbe) matches(row []any) (bool, error) {
	if probe.useBounds {
		bounds := probe.bounds
		if value, ok := integerOperand(row[bounds.column]); ok {
			return value >= bounds.minimum && value <= bounds.maximum, nil
		}
	}
	return probe.filter(row)
}

func (p *simpleJoinPlan) probeRows(ctx context.Context, where Expr) (joinProbe, error) {
	probe := joinProbe{rows: p.left.Rows, filter: p.leftFilter}
	if probe.filter == nil {
		return probe, nil
	}
	if p.where == nil && p.rightFilter == nil {
		probe.bounds, probe.useBounds = bindIntegerBounds(where, p.leftIndex)
		if probe.useBounds {
			rows, ordered, err := probe.bounds.orderedPrimaryKeyRows(ctx, p.left)
			if ordered {
				probe.rows, probe.filter = rows, nil
			}
			return probe, err
		}
	}
	rows, used, err := indexedJoinRows(ctx, p.left, p.leftIndex, where)
	if used {
		probe.rows = rows
	}
	return probe, err
}

// A selective probe can reuse the constraint hash maintained by writes.
// Both indexes use comparableKeyPart. Copy only matching bucket heads and
// keep the complete right-input cache independent of the current probe.
func (p *simpleJoinPlan) rightIndexForProbe(ctx context.Context, left [][]any, where Expr) (*simpleJoinRightIndex, error) {
	if err := checkCtx(ctx); err != nil {
		return nil, err
	}
	if len(left) == 0 {
		return &simpleJoinRightIndex{}, nil
	}
	if len(left) <= len(p.right.Rows)/rowsPerIndexProbe && p.rightTextGroupColumn == 0 {
		col := p.right.Cols[p.rightKey]
		if col.Constraint == storage.PrimaryKey || col.Constraint == storage.Unique {
			if hash := currentConstraintIndex(p.right, p.rightKey); hash != nil {
				if len(hash.multi) == 0 {
					return p.probeUniqueKeys(ctx, left, hash.get)
				}
			} else if p.rightFilter == nil && len(p.right.Rows) >= minPhysicalOrderRows {
				order, err := physicalIntegerOrder(ExecEnv{ctx: ctx}, p.right, p.rightKey)
				if err != nil {
					return nil, err
				}
				if order == integerOrderStrict {
					return p.probeUniqueKeys(ctx, left, p.orderedJoinKey)
				}
			}
		}
	}
	if p.rightFilter != nil {
		rows, used, err := indexedJoinRows(ctx, p.right, p.rightIndex, where)
		if err != nil {
			return nil, err
		}
		if used {
			return p.buildRightIndex(ctx, rows)
		}
	}
	return p.rightRowsByKey(ctx)
}

func (p *simpleJoinPlan) orderedJoinKey(key any) (int, bool) {
	value, ok := integerOperand(key)
	if !ok {
		return 0, false
	}
	id, found := orderedIntegerPosition(p.right.Rows, p.rightKey, value)
	// Preserve comparableKeyPart's distinction between int and int64.
	return id, found && p.right.Rows[id][p.rightKey] == key
}

func (p *simpleJoinPlan) probeUniqueKeys(ctx context.Context, left [][]any, lookup func(any) (int, bool)) (*simpleJoinRightIndex, error) {
	index := &simpleJoinRightIndex{rows: p.right.Rows, byKey: make(map[any]int, len(left))}
	for i, row := range left {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		v := row[p.leftKey]
		if v == nil {
			continue
		}
		key := comparableKeyPart(v)
		id, found := lookup(key)
		if !found {
			continue
		}
		if p.rightFilter != nil {
			match, err := p.rightFilter(index.rows[id])
			if err != nil {
				return nil, err
			}
			if !match {
				continue
			}
		}
		if p.rightCountsOnly {
			index.byKey[key] = 1
		} else {
			index.byKey[key] = id + 1
		}
	}
	index.distinct = len(index.byKey)
	return index, nil
}
