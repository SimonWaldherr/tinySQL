package engine

import (
	"fmt"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

var streamPlanPool = sync.Pool{
	New: func() any { return &simpleSelectPlan{} },
}

func releaseStreamPlan(plan *simpleSelectPlan) {
	// Drop the loaded table, decoded keys and any filter that closes over this
	// execution before the next owner borrows the plan.
	releaseSubqueryResultCache(plan.statementCache)
	*plan = simpleSelectPlan{}
	streamPlanPool.Put(plan)
}

// pagedSimpleSelectSource is a query-private, bounded cursor description for
// a read-only ModePagedIndex table. indexName empty selects the table B+Tree;
// otherwise startKey..endKey is an inclusive secondary-index interval.
//
// It deliberately stores encoded keys rather than decoded candidate rows. The
// latter was the old PagedIndexRows path and forced all matching BLOBs into
// memory before ResultStream could produce even one row.
type pagedSimpleSelectSource struct {
	tenant      string
	table       string
	indexName   string
	startKey    []byte
	endKey      []byte
	prefixBytes int
	next        *storage.IndexNextBounds
	keyList     *pagedKeyList
	sequence    *sequencePage

	// The range key supplies the first ORDER BY term. Finish the group
	// containing the last page row before stopping the cursor.
	orderedPrefix bool
}

// buildStreamingSimpleSelectPlanInto is the direct-stream counterpart of
// buildSimpleSelectPlanInto. Read-only paged artifacts use schema metadata plus a
// cursor description, avoiding LoadTable/PagedIndexRows before the first row.
// The caller has already checked streamableSimpleSelect. Mutable paged
// databases deliberately retain the regular locked path: their
// pager roots can change between cursor batches, so pretending that a long
// stream were an immutable snapshot would weaken query consistency.
func buildStreamingSimpleSelectPlanInto(plan *simpleSelectPlan, env ExecEnv, s *Select) (bool, error) {
	// A stream can transfer its execution plan to a producer goroutine.
	// Keep statement resources alive until that plan is released, even if
	// planning returned early or replaced the plan with a cached template.
	env.subqueryCache = newSubqueryResultCache()
	defer func() { plan.statementCache = env.subqueryCache }()
	metadata, paged, err := env.db.PagedIndexMetadata(env.tenant, s.From.Table)
	if err != nil {
		return true, err
	}
	if !paged {
		handled, err := buildLoadedSimpleSelectPlanInto(plan, env, s)
		if handled && err == nil {
			_, err = narrowIntegerRange(env, plan, false)
		}
		return handled, err
	}
	if !env.db.IsReadOnly() {
		return buildSimpleSelectPlanInto(plan, env, s)
	}

	source := &pagedSimpleSelectSource{tenant: env.tenant, table: s.From.Table}

	if _, ok := s.Where.(*InExpr); ok {
		list, err := planPagedKeyList(env, metadata, s, simpleColumnIndex(metadata, aliasOr(s.From)))
		if err != nil {
			return true, err
		}
		if list != nil {
			if ok, err := list.prepare(plan, env, metadata, s); !ok || err != nil {
				return ok, err
			}
			source.keyList = list
			plan.pagedSource = source
			return true, nil
		}
	}
	template, ok, err := loadSimpleSelectPlanTemplate(metadata, s, true)
	if !ok || err != nil {
		return ok, err
	}
	*plan = *template
	bindSimpleSelectExecution(plan, env)
	plan.table = metadata
	resetSimplePlanAccess(plan, 0)

	// A complete equality predicate on a unique index maps to one physical key.
	if idx, values, residual := selectSecondaryIndex(metadata, plan.colIndex, s.Where); idx != nil && len(values) == len(idx.Columns) {
		source.setPoint(plan, idx, values, residual)
	} else if rangePlan, haveRange := selectRangeIndexWithBounds(metadata, plan.colIndex, s.Where, pagedStreamRangeBounds); haveRange {
		source.setRange(plan, rangePlan)
	} else {
		plan.scanType = "PAGED TABLE SCAN"
	}
	plan.pagedSource = source
	return true, nil
}

func (source *pagedSimpleSelectSource) openCursor(db *storage.DB) (*storage.PagedRowCursor, error) {
	cursor, ok, err := db.OpenPagedIndexRangeCursor(source.tenant, source.table, source.indexName, source.startKey, source.endKey)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("paged index %q is unavailable", source.indexName)
	}
	if source.next != nil {
		cursor.FilterNextComponent(source.prefixBytes, *source.next)
	}
	return cursor, nil
}

func (source *pagedSimpleSelectSource) setPoint(plan *simpleSelectPlan, idx *storage.SecondaryIndex, values []any, residual bool) {
	start := storage.CanonicalIndexKey(values)
	source.indexName = idx.Name
	source.startKey = start
	source.endKey = start // The cursor's bounds are inclusive.
	if !idx.Unique {
		// Include extensions of a non-unique key up to the next component.
		source.endKey = append(append([]byte(nil), start...), 0xff)
	}
	plan.scanType = "PAGED INDEX POINT SEEK"
	plan.pagedSingleRow = idx.Unique
	plan.indexName = idx.Name
	plan.indexPredicates = idx.Columns[:len(values)]
	plan.indexPredicatesAreColumns = true
	plan.residualFilter = residual
	plan.coveringIndex = projectionsCoveredByIndex(plan.projs, idx, plan.table)
}

// Bounds deliberately include exclusive endpoints. Recheck the full WHERE
// after decoding each candidate, before counting it toward OFFSET or LIMIT.
func (source *pagedSimpleSelectSource) setRange(plan *simpleSelectPlan, r *rangeIndexPlan) {
	prefix := append([]any(nil), r.prefix...)
	prefixKey := storage.CanonicalIndexKey(prefix)
	if r.lo.Absent {
		source.startKey = prefixKey
	} else {
		source.startKey = storage.CanonicalIndexKey(append(prefix, r.lo.Value))
	}
	if r.hi.Absent {
		source.endKey = append(append([]byte(nil), prefixKey...), 0xff)
	} else {
		end := storage.CanonicalIndexKey(append(prefix, r.hi.Value))
		source.endKey = append(end, 0xff)
	}
	source.indexName = r.index.Name
	source.prefixBytes = len(prefixKey)
	source.next = r.next
	plan.scanType = "PAGED INDEX RANGE SCAN"
	plan.indexName = r.index.Name
	plan.indexPredicates = r.predicates
	plan.residualFilter = true
	plan.coveringIndex = projectionsCoveredByIndex(plan.projs, r.index, plan.table)
}

// Read-only paged tables expose no rows for profiling. Only use numeric
// columns whose declared storage determines their index encoding.
func pagedStreamRangeBounds(table *storage.Table, pos int, term rangeTerm) (storage.IndexRangeBound, storage.IndexRangeBound, bool) {
	wantFloat, ok := pagedStreamRangeKind(table.Cols[pos])
	if !ok {
		return term.lo, term.hi, false
	}
	convert := func(bound storage.IndexRangeBound) (storage.IndexRangeBound, bool) {
		if bound.Absent {
			return bound, true
		}
		if !isNumericSQLValue(bound.Value) {
			return bound, false
		}
		// At and above 2^53 more than one integer can compare equal to
		// the same float. Narrowing that bound can discard matching IDs.
		if f, real := bound.Value.(float64); real && !wantFloat && (f <= -0x1p53 || f >= 0x1p53) {
			return bound, false
		}
		value, ok := coerceRangeBound(bound.Value, wantFloat)
		if !ok || !storage.IndexRangeComponentEncodable(value) {
			return bound, false
		}
		bound.Value = value
		return bound, true
	}
	lo, ok := convert(term.lo)
	if !ok {
		return lo, term.hi, false
	}
	hi, ok := convert(term.hi)
	if !ok {
		return lo, hi, false
	}
	lo, hi = normalizeSignedZeroBounds(lo, hi)
	return lo, hi, true
}

func pagedStreamRangeKind(column storage.Column) (wantFloat bool, ok bool) {
	switch column.Affinity {
	case storage.AffinityInteger:
		return false, true
	case storage.AffinityReal:
		return true, true
	case storage.AffinityNumeric:
		return false, false
	}
	switch column.Type {
	case storage.IntType, storage.Int8Type, storage.Int16Type, storage.Int32Type, storage.Int64Type:
		return false, true
	case storage.Float32Type, storage.Float64Type, storage.FloatType:
		return true, true
	default:
		return false, false
	}
}
