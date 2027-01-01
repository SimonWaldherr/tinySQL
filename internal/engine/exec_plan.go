// Compiling a SELECT into a plan, and caching that plan across executions of
// the same statement text. Also index selection: which secondary or constraint
// index a predicate can seek, and whether seeking it beats scanning.
package engine

import (
	"context"
	"errors"
	"math"
	"sort"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func buildSimpleSelectPlan(env ExecEnv, s *Select) (*simpleSelectPlan, bool, error) {
	var plan simpleSelectPlan
	ok, err := buildSimpleSelectPlanInto(&plan, env, s)
	if !ok || err != nil {
		return nil, ok, err
	}
	return &plan, true, nil
}

func buildSimpleSelectPlanInto(plan *simpleSelectPlan, env ExecEnv, s *Select) (bool, error) {
	// Trigger pseudo-columns require the general evaluator's ambient bindings.
	if env.triggerRow != nil {
		return false, nil
	}
	if !simpleSelectEligible(s) {
		return false, nil
	}
	if env.profile != nil && env.profile.statementLifecycle {
		var phase *queryPhase
		env, phase = startQueryPhase(env, "PLAN/INDEX", "simple SELECT planning and source access")
		defer phase.finish(0)
	}

	// ModePagedIndex exposes table schema and index roots without loading row
	// pages. For a complete equality predicate or list of unique text keys,
	// resolve the B+Tree entries and materialize only the located rows.
	if metadata, paged, metaErr := env.db.PagedIndexMetadata(env.tenant, s.From.Table); metaErr != nil {
		return true, metaErr
	} else if paged {
		if s.Limit != nil && *s.Limit == 0 {
			template, ok, err := loadSimpleSelectPlanTemplate(metadata, s, true)
			if !ok || err != nil {
				return ok, err
			}
			*plan = *template
			bindSimpleSelectExecution(plan, env)
			plan.table = metadata
			if _, ok, err := simpleLimitZeroPlan(env, plan); !ok || err != nil {
				return ok, err
			}
			return true, nil
		}
		colIndex := simpleColumnIndex(metadata, aliasOr(s.From))
		if list, err := planPagedKeyList(env, metadata, s, colIndex); err != nil {
			return true, err
		} else if list != nil {
			if ok, err := list.prepare(plan, env, metadata, s); !ok || err != nil {
				return ok, err
			}
			return true, list.load(env, plan)
		}
		idx, values, residual := selectSecondaryIndex(metadata, colIndex, s.Where)
		point := idx != nil && len(values) == len(idx.Columns)
		if env.db.IsReadOnly() && (s.Limit == nil || *s.Limit > 0) && (!point || !idx.Unique) {
			template, ok, err := loadSimpleSelectPlanTemplate(metadata, s, true)
			if !ok || err != nil {
				return ok, err
			}
			*plan = *template
			bindSimpleSelectExecution(plan, env)
			plan.table = metadata
			resetSimplePlanAccess(plan, 0)
			source := &pagedSimpleSelectSource{tenant: env.tenant, table: s.From.Table}
			if s.Distinct {
				// Unordered DISTINCT keeps the first physical occurrence.
				plan.scanType = "PAGED TABLE SCAN"
			} else if point {
				source.setPoint(plan, idx, values, residual)
			} else if page := planSequencePage(env, plan); page != nil {
				source.sequence = page
				plan.scanType = "PAGED INTEGER SEQUENCE"
				plan.orderedIndexPage = true
			} else if r, found := selectRangeIndexWithBounds(metadata, colIndex, s.Where, pagedSQLRangeBounds); found {
				source.setRange(plan, r)
				if pagedRangeLeadsOrder(plan, r) {
					plan.orderedIndexPage = r.index.Unique && len(r.prefix)+1 == len(r.index.Columns) && len(plan.orderCols) == 1
					source.orderedPrefix = !plan.orderedIndexPage && plan.limit != nil && pagedPagePredicateSafe(plan, r, plan.where)
				}
			} else {
				plan.scanType = "PAGED TABLE SCAN"
			}
			// Defer row access until execution. EXPLAIN needs only the source.
			plan.pagedSource = source
			return true, nil
		}
		if point {
			rows, exists, seekErr := env.db.PagedIndexRows(env.tenant, s.From.Table, idx.Name, values)
			if seekErr != nil {
				return true, seekErr
			}
			if exists {
				// Compile/cache from immutable schema metadata. Candidate rows live
				// only on this plan copy, so a template never retains a decoded BLOB.
				template, ok, err := loadSimpleSelectPlanTemplate(metadata, s, true)
				if !ok || err != nil {
					return ok, err
				}
				*plan = *template
				bindSimpleSelectExecution(plan, env)
				plan.table = metadata
				resetSimplePlanAccess(plan, len(rows))
				plan.rows = rows
				plan.scanType = "PAGED INDEX POINT SEEK"
				plan.indexName = idx.Name
				plan.indexPredicates = idx.Columns[:len(values)]
				plan.indexPredicatesAreColumns = true
				plan.residualFilter = residual
				plan.coveringIndex = projectionsCoveredByIndex(plan.projs, idx, metadata)
				plan.estimatedRows = len(rows)
				return true, nil
			}
		}
	}
	return buildLoadedSimpleSelectPlanInto(plan, env, s)
}

// buildLoadedSimpleSelectPlanInto plans an already-eligible SELECT once any
// paged index source has been handled.
func buildLoadedSimpleSelectPlanInto(plan *simpleSelectPlan, env ExecEnv, s *Select) (bool, error) {
	table, err := env.db.Get(env.tenant, s.From.Table)
	if err != nil {
		schema, name := splitObjectName(s.From.Table)
		if mv, ok := env.db.Catalog().GetMaterializedView(schema, name); ok {
			// Streamed table scans never evaluate subqueries during raw
			// projection. A source view refresh may run a full SELECT.
			viewEnv := env
			if viewEnv.subqueryCache == nil {
				viewEnv.subqueryCache = newSubqueryResultCache()
				defer releaseSubqueryResultCache(viewEnv.subqueryCache)
			}
			table, err = ensureMaterializedViewCache(viewEnv, s.From.Table, mv)
			if err != nil {
				return true, err
			}
		} else if isCatalogViewSource(env, s.From.Table) {
			return false, nil
		} else {
			return true, err
		}
	}
	// Probe a complete text-key list before compiling its membership filter.
	// Only the projection and ordering are reusable across parameter sets.
	predicate := s.Where
	var keyRows []int
	if in, ok := predicate.(*InExpr); ok && (s.Limit == nil || *s.Limit != 0) {
		keyRows, err = warmTextKeyRows(env.ctx, table, simpleColumnIndex(table, aliasOr(s.From)), in)
		if err != nil {
			return true, err
		}
		if keyRows != nil {
			predicate = nil
		}
	}
	template, ok, err := loadSimpleTemplateForPredicate(table, s, false, predicate)
	if !ok || err != nil {
		return ok, err
	}
	*plan = *template
	bindSimpleSelectExecution(plan, env)
	if s.Limit != nil && *s.Limit == 0 {
		if _, ok, err := simpleLimitZeroPlan(env, plan); !ok || err != nil {
			return ok, err
		}
		return true, nil
	}
	resetSimplePlanAccess(plan, len(table.Rows))
	if keyRows != nil {
		plan.where = s.Where
		plan.rowIDs = keyRows
		plan.scanType = "INDEX MULTI SEEK"
		plan.filterFullyCovered = true
		plan.estimatedRows = len(keyRows)
		return true, nil
	}
	if !s.Distinct && len(s.DistinctOn) == 0 && len(plan.orderCols) > 0 && plan.limit != nil && *plan.limit > 0 {
		if used, err := selectIntegerIndexPage(env.ctx, plan, env.driverPage); used || err != nil {
			return true, err
		}
	}
	if s.Where != nil {
		if err := selectSimplePlanIndexRows(env.ctx, plan, s.Where); err != nil {
			return true, err
		}
	}
	return true, nil
}

// selectSimplePlanIndexRows shares candidate selection between projections
// and aggregates. Residual predicates are still evaluated against every
// candidate, and sorted row IDs preserve scan-order accumulation semantics.
func selectSimplePlanIndexRows(ctx context.Context, plan *simpleSelectPlan, where Expr) error {
	table := plan.table
	if idx, pos, key := simpleTextPointIndex(table, plan.colIndex, where); idx != nil {
		column := table.Cols[pos]
		if column.Constraint == storage.PrimaryKey || column.Constraint == storage.Unique {
			// The constraint hash is already maintained by writes. Reuse it
			// when present and keep the secondary seek for a cold table.
			if hash := currentConstraintIndex(table, pos); hash != nil {
				rowID, found := hash.get(key)
				if !found || rowID >= 0 {
					plan.rowIDs = plan.rowIDBuf[:0]
					if found {
						plan.rowIDs = append(plan.rowIDs, rowID)
					}
					setConstraintIndexAccess(plan, plan.rowIDs, column.Name, false)
					// Non-text cells can use a formatted hash key. Only an
					// exact stored string makes the comparison redundant.
					plan.filterFullyCovered = !found || exactTextKey(table, rowID, pos, key)
					return nil
				}
			}
		}
		return seekSimplePlanSecondaryIndex(plan, idx, []any{key}, false)
	}
	if predicate, ok := where.(*Binary); ok && predicate.Op == "=" {
		if col, value, found := literalEqualityTerm(predicate, plan.colIndex); found && isIntegerSQLValue(value) &&
			table.Cols[col].Constraint == storage.PrimaryKey && table.Cols[col].Type == storage.IntType &&
			!hasSecondaryIndexPrefix(table, table.Cols[col].Name) {
			rows, err := constraintPointRows(ctx, table, col, value, plan.rowIDBuf[:0])
			if err != nil {
				return err
			}
			setConstraintIndexAccess(plan, rows, table.Cols[col].Name, false)
			return nil
		}
	}
	idx, values, residual := selectSecondaryIndex(table, plan.colIndex, where)
	// A complete unique key has at most one candidate. A different
	// index with an equally long prefix and a range can span many rows.
	if idx != nil && idx.Unique && len(values) == len(idx.Columns) {
		return seekSimplePlanSecondaryIndex(plan, idx, values, residual)
	}
	rangePlan, haveRange := selectRangeIndex(table, plan.colIndex, where)
	// A range plan is preferred only when it matches at least as many equality
	// columns as the equality-only plan would. Then it is the same key prefix plus
	// one bounded column, so it is strictly narrower. When the equality plan
	// matches more columns — its index covers predicates the range index does not —
	// it stays, because comparing across different indexes would need selectivity
	// estimates this planner does not have.
	if haveRange && idx != nil && len(rangePlan.prefix) < len(values) {
		haveRange = false
	}
	if haveRange {
		idx = nil
	}
	if idx != nil {
		return seekSimplePlanSecondaryIndex(plan, idx, values, residual)
	} else if haveRange {
		// Equality prefix plus one range column. The range does not constrain
		// trailing index columns, so the result is a superset and the residual
		// WHERE still runs — which is what lets a two-dimensional predicate such
		// as a bounding box narrow to one band and filter the other axis.
		rowIDs, seekErr := table.LookupSecondaryIndexRangeNext(rangePlan.index, rangePlan.prefix, rangePlan.lo, rangePlan.hi, rangePlan.next)
		if seekErr != nil {
			if !errors.Is(seekErr, storage.ErrIndexRangeUnsupported) {
				return seekErr
			}
			// The index cannot order this range after all; leave the plan as the
			// table scan resetSimplePlanAccess already set up.
		} else {
			plan.rowIDs = rowIDs
			plan.scanType = "INDEX RANGE SCAN"
			plan.indexName = rangePlan.index.Name
			plan.indexPredicates = rangePlan.predicates
			plan.residualFilter = true
			plan.coveringIndex = projectionsCoveredByIndex(plan.projs, rangePlan.index, table)
			plan.estimatedRows = len(rowIDs)
		}
	} else if rowIDs, column, residual, err := selectConstraintIndex(ctx, table, plan.colIndex, where, plan.rowIDBuf[:0]); err != nil {
		return err
	} else if rowIDs != nil {
		setConstraintIndexAccess(plan, rowIDs, column, residual)
	}
	if plan.scanType == "TABLE SCAN" {
		rowIDs, used, err := selectIndexChoices(ctx, table, plan.colIndex, where)
		if err != nil {
			return err
		}
		if used {
			plan.rowIDs = rowIDs
			plan.scanType = "INDEX MULTI SEEK"
			plan.residualFilter = true
			plan.estimatedRows = len(rowIDs)
		}
	}
	// nil denotes an unrestricted scan; a successful empty seek must remain
	// an empty candidate set, including for an ungrouped COUNT/SUM.
	if plan.scanType != "TABLE SCAN" && plan.rowIDs == nil {
		plan.rowIDs = []int{}
	}
	return nil
}

func setConstraintIndexAccess(plan *simpleSelectPlan, rowIDs []int, column string, residual bool) {
	plan.rowIDs = rowIDs
	plan.scanType = "CONSTRAINT INDEX POINT SEEK"
	plan.indexName = column
	plan.residualFilter = residual
	plan.filterFullyCovered = !residual
	plan.estimatedRows = len(rowIDs)
}

func hasSecondaryIndexPrefix(table *storage.Table, column string) bool {
	for _, index := range table.Indexes {
		if index != nil && len(index.Columns) != 0 && strings.EqualFold(index.Columns[0], column) {
			return true
		}
	}
	return false
}

// A single text equality against the only index has no competing range or
// compound seek. Keep fresh ANALYZE statistics on the cost-based path.
func simpleTextPointIndex(table *storage.Table, colIndex map[string]int, where Expr) (*storage.SecondaryIndex, int, any) {
	if len(table.Indexes) != 1 || table.Stats != nil && !table.Stats.Stale {
		return nil, 0, nil
	}
	b, ok := where.(*Binary)
	if !ok || b.Op != "=" {
		return nil, 0, nil
	}
	pos, value, found := literalEqualityTerm(b, colIndex)
	if _, text := value.(string); !found || !text {
		return nil, 0, nil
	}
	for _, idx := range table.Indexes {
		if idx == nil || !idx.Filter.Includes(value) || !idx.Unique || len(idx.Columns) != 1 {
			break
		}
		indexedPos, err := table.ColIndex(idx.Columns[0])
		if err == nil && indexedPos == pos {
			return idx, pos, value
		}
	}
	return nil, 0, nil
}

func seekSimplePlanSecondaryIndex(plan *simpleSelectPlan, idx *storage.SecondaryIndex, values []any, residual bool) error {
	var rowIDs []int
	var err error
	if len(values) == len(idx.Columns) {
		plan.scanType = "INDEX POINT SEEK"
		rowIDs, err = plan.table.LookupSecondaryIndexPoint(idx, values)
	} else {
		plan.scanType = "INDEX PREFIX SEEK"
		rowIDs, err = plan.table.LookupSecondaryIndexPrefix(idx, values)
	}
	if err != nil {
		return err
	}
	if rowIDs == nil {
		rowIDs = emptyRowIDs
	}
	plan.rowIDs = rowIDs
	plan.indexName = idx.Name
	plan.indexPredicates = idx.Columns[:len(values)]
	plan.indexPredicatesAreColumns = true
	plan.residualFilter = residual
	plan.coveringIndex = projectionsCoveredByIndex(plan.projs, idx, plan.table)
	plan.estimatedRows = len(rowIDs)
	return nil
}

// resetSimplePlanAccess clears value-dependent state retained by a cached
// query shape. Prepared parameters and table mutations can change the access
// path on every execution.
func resetSimplePlanAccess(plan *simpleSelectPlan, rows int) {
	plan.rowIDs = nil
	plan.orderedIndexPage = false
	plan.rows = nil
	plan.pagedSource = nil
	plan.scanType = "TABLE SCAN"
	plan.indexName = ""
	plan.indexPredicates = nil
	plan.indexPredicatesAreColumns = false
	plan.residualFilter = false
	plan.filterFullyCovered = false
	plan.coveringIndex = false
	plan.estimatedRows = rows
}

func loadSimpleSelectPlanTemplate(table *storage.Table, s *Select, reusableSchema bool) (*simpleSelectPlan, bool, error) {
	return loadSimpleTemplateForPredicate(table, s, reusableSchema, s.Where)
}

// The same statement can require its full filter again after a key type
// changes or the constraint cache is dropped. Never mix the two templates.
func loadSimpleTemplateForPredicate(table *storage.Table, s *Select, reusableSchema bool, predicate Expr) (*simpleSelectPlan, bool, error) {
	cache := s.simplePlanCache
	cacheable := cache != nil && simplePlanCacheSafe(predicate)
	if cacheable {
		if entry := cache.entry.Load(); simpleSelectPlanCacheEntryMatches(entry, table, reusableSchema, predicate) {
			return entry.plan, true, nil
		}
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if entry := cache.entry.Load(); simpleSelectPlanCacheEntryMatches(entry, table, reusableSchema, predicate) {
			return entry.plan, true, nil
		}
	}

	colIndex := simpleColumnIndex(table, aliasOr(s.From))

	var projs []simpleProjection
	var outputCols []string
	if len(s.Projs) == 1 && s.Projs[0].Star && s.Projs[0].Alias == "" {
		// SELECT * FROM t (single table, no join — guaranteed by
		// simpleSelectEligible): expand directly into one raw-column
		// projection per table column instead of falling back to the
		// general Row-map path. Star previously disqualified the fast path
		// entirely, making "SELECT *" tens of times slower than an
		// equivalent narrow SELECT on the same table.
		projs, outputCols = buildSimpleSelectStarProjections(table, aliasOr(s.From))
	} else {
		var projOk bool
		projs, outputCols, projOk = buildSimpleSelectProjections(s.Projs, colIndex)
		if !projOk {
			return nil, false, nil
		}
	}
	orderExprs, ok := buildSimpleSelectOrderExprs(s.OrderBy, projs, colIndex)
	if !ok {
		return nil, false, nil
	}
	filter := buildRawFilter(colIndex, predicate)
	if filter == nil {
		return nil, false, nil
	}

	plan := &simpleSelectPlan{
		table:         table,
		colIndex:      colIndex,
		projs:         projs,
		orderBy:       s.OrderBy,
		orderExprs:    orderExprs,
		orderCols:     simpleSelectOrderCols(orderExprs, colIndex, len(table.Cols)),
		where:         predicate,
		filter:        filter,
		limit:         s.Limit,
		offset:        s.Offset,
		outputCols:    outputCols,
		rowMapCap:     simpleProjectionMapCap(projs),
		scanType:      "TABLE SCAN",
		estimatedRows: len(table.Rows),
	}
	compileConfigProjections(plan)
	if cacheable {
		cache.entry.Store(&simpleSelectPlanCacheEntry{
			table:    table,
			colCount: len(table.Cols),
			plan:     plan,
		})
	}
	return plan, true, nil
}

func simpleSelectPlanCacheEntryMatches(entry *simpleSelectPlanCacheEntry, table *storage.Table, reusableSchema bool, predicate Expr) bool {
	return entry != nil && entry.plan != nil && (entry.plan.where == nil) == (predicate == nil) && entry.colCount == len(table.Cols) &&
		(entry.table == table || (reusableSchema && sameSimplePlanSchema(entry.table, table)))
}

// sameSimplePlanSchema is intentionally narrower than a general table
// equality check. It permits page-store queries to reuse a compiled plan
// across independent schema-only Table instances while rejecting anything
// that could change column resolution or raw-value interpretation.
func sameSimplePlanSchema(a, b *storage.Table) bool {
	if a == nil || b == nil || len(a.Cols) != len(b.Cols) {
		return false
	}
	for i := range a.Cols {
		left, right := a.Cols[i], b.Cols[i]
		if !strings.EqualFold(left.Name, right.Name) || left.Type != right.Type || left.DeclaredType != right.DeclaredType || left.Affinity != right.Affinity || left.Constraint != right.Constraint || left.NotNull != right.NotNull {
			return false
		}
	}
	return true
}

// simplePlanCacheSafe rejects bound forms whose compiled filter captures the
// current parameter value (LIKE/IN/regexp). Plain comparisons use a dynamic
// bound-literal filter and are safe to reuse.
func simplePlanCacheSafe(expr Expr) bool {
	switch ex := expr.(type) {
	case nil, *VarRef:
		return true
	case *Literal:
		return !ex.Parameter
	case *Unary:
		return simplePlanCacheSafe(ex.Expr)
	case *IsNull:
		return simplePlanCacheSafe(ex.Expr)
	case *Binary:
		if ex.Op == "AND" || ex.Op == "OR" || isComparisonOp(ex.Op) {
			return simplePlanCacheSafeComparisonSide(ex.Left) && simplePlanCacheSafeComparisonSide(ex.Right)
		}
		return !exprContainsBoundParameter(expr)
	default:
		return !exprContainsBoundParameter(expr)
	}
}

func simplePlanCacheSafeComparisonSide(expr Expr) bool {
	switch ex := expr.(type) {
	case *Literal:
		return true // dynamic comparison filters dereference Parameter literals
	case *Binary:
		return simplePlanCacheSafe(ex)
	default:
		return !exprContainsBoundParameter(expr)
	}
}

func exprContainsBoundParameter(expr Expr) bool {
	switch ex := expr.(type) {
	case *CaseExpr:
		if exprContainsBoundParameter(ex.Operand) || exprContainsBoundParameter(ex.Else) {
			return true
		}
		for _, branch := range ex.Whens {
			if exprContainsBoundParameter(branch.When) || exprContainsBoundParameter(branch.Then) {
				return true
			}
		}
		return false
	case nil:
		return false
	case *Literal:
		return ex.Parameter
	case *Unary:
		return exprContainsBoundParameter(ex.Expr)
	case *Binary:
		return exprContainsBoundParameter(ex.Left) || exprContainsBoundParameter(ex.Right)
	case *IsNull:
		return exprContainsBoundParameter(ex.Expr)
	case *LikeExpr:
		return exprContainsBoundParameter(ex.Expr) || exprContainsBoundParameter(ex.Pattern) || exprContainsBoundParameter(ex.Escape)
	case *RegexpExpr:
		return exprContainsBoundParameter(ex.Expr) || exprContainsBoundParameter(ex.Pattern)
	case *InExpr:
		if exprContainsBoundParameter(ex.Expr) {
			return true
		}
		for _, value := range ex.Values {
			if exprContainsBoundParameter(value) {
				return true
			}
		}
	case *FuncCall:
		if exprContainsBoundParameter(ex.Filter) {
			return true
		}
		for _, arg := range ex.Args {
			if exprContainsBoundParameter(arg) {
				return true
			}
		}
	}
	return false
}

// selectSecondaryIndex extracts equality terms from a simple WHERE tree and
// chooses the cheapest matching index prefix. Fresh ANALYZE statistics estimate
// cardinality from column distinct counts; before ANALYZE (or after DML marked
// statistics stale) it deterministically falls back to the longest prefix.
// Other predicates stay as residual filters and are still evaluated by the
// normal raw evaluator.
func selectSecondaryIndex(table *storage.Table, colIndex map[string]int, where Expr) (*storage.SecondaryIndex, []any, bool) {
	if where == nil || len(table.Indexes) == 0 {
		return nil, nil, false
	}
	equalities := make(map[int]any)
	totalTerms := collectSecondaryEqualityTerms(where, table, colIndex, equalities)
	if len(equalities) == 0 {
		return nil, nil, false
	}
	var chosen *storage.SecondaryIndex
	var values []any
	bestEstimate := 0.0
	var nameBuf [8]string
	indexNames := nameBuf[:0]
	for name := range table.Indexes {
		indexNames = append(indexNames, name)
	}
	sort.Strings(indexNames)
	for _, indexName := range indexNames {
		idx := table.Indexes[indexName]
		candidate := make([]any, 0, len(idx.Columns))
		for _, column := range idx.Columns {
			pos, err := table.ColIndex(column)
			if err != nil {
				break
			}
			value, ok := equalities[pos]
			if !ok {
				break
			}
			value = secondaryIndexEqualityKey(table, pos, value)
			// SQL's current int/float comparison semantics intentionally allow
			// values such as 1 and 1.0 to compare equal, while the durable
			// secondary-index encoding keeps their types distinct. A numeric seek
			// is therefore valid only when no differently encoded row can match
			// this literal. Stop before an unsafe numeric component and retain
			// it as a residual filter; a preceding text/bool prefix remains safe.
			if isNumericSQLValue(value) && !numericSecondaryIndexSeekSafe(table, pos, value) {
				break
			}
			candidate = append(candidate, value)
		}
		if len(candidate) == 0 {
			continue
		}
		if idx.Filter == storage.IndexExpression {
			if !indexPredicateImplied(where, idx.Predicate) {
				continue
			}
		} else if !idx.Filter.Includes(candidate[0]) {
			continue
		}
		estimate := estimateSecondaryIndexRows(table, idx, len(candidate))
		if chosen != nil && !preferSecondaryIndex(idx, len(candidate), estimate, chosen, len(values), bestEstimate) {
			continue
		}
		chosen, values, bestEstimate = idx, candidate, estimate
	}
	if chosen == nil {
		return nil, nil, false
	}
	// An index expected to return the full table costs more than a sequential
	// scan because it still has to visit rows through RowIDs.
	if table.Stats != nil && !table.Stats.Stale && len(table.Rows) > 0 && bestEstimate >= float64(len(table.Rows)) {
		return nil, nil, false
	}
	return chosen, values, chosen.Filter == storage.IndexExpression || totalTerms != len(values)
}

// A nil candidate list means no applicable constraint. An indexed miss
// returns a non-nil empty list, including for whole-table aggregates.
func selectConstraintIndex(ctx context.Context, table *storage.Table, colIndex map[string]int, where Expr, dst []int) ([]int, string, bool, error) {
	if table == nil || where == nil {
		return nil, "", false, nil
	}
	// Avoid allocating the equality map for a single point lookup.
	if predicate, single := where.(*Binary); single && predicate.Op == "=" {
		col, value, ok := extractConstraintEquality(predicate, table, colIndex, false)
		if !ok || col < 0 || col >= len(table.Cols) {
			return nil, "", false, nil
		}
		column := table.Cols[col]
		if column.Constraint != storage.PrimaryKey && column.Constraint != storage.Unique {
			return nil, "", false, nil
		}
		rows, err := constraintPointRows(ctx, table, col, value, dst)
		return rows, column.Name, false, err
	}
	equalities := make(map[int]any)
	collectConstraintEqualityTerms(where, table, colIndex, equalities, false)
	for col, value := range equalities {
		if col < 0 || col >= len(table.Cols) {
			continue
		}
		column := table.Cols[col]
		if column.Constraint != storage.PrimaryKey && column.Constraint != storage.Unique {
			continue
		}
		// Even one extracted equality can have a residual such as IS NULL.
		rows, err := constraintPointRows(ctx, table, col, value, dst)
		return rows, column.Name, true, err
	}
	return nil, "", false, nil
}

func constraintPointRows(ctx context.Context, table *storage.Table, col int, value any, dst []int) ([]int, error) {
	var hash *constraintIndexEntry
	if key, integer := integerOperand(value); integer {
		var ordered bool
		var err error
		hash, ordered, err = integerKeyIndex(ctx, table, col)
		if err != nil {
			return nil, err
		}
		if ordered {
			if id, ok := orderedIntegerPosition(table.Rows, col, key); ok {
				return append(dst[:0], id), nil
			}
			return emptyRowIDs, nil
		}
	} else {
		hash = getConstraintIndex(table, col)
	}
	rows := lookupConstraintIndexRowsInto(hash, value, dst)
	if rows == nil {
		rows = emptyRowIDs
	}
	return rows, nil
}

var emptyRowIDs = []int{}

func extractConstraintEquality(b *Binary, table *storage.Table, colIndex map[string]int, warmOnly bool) (int, any, bool) {
	if b.Op != "=" {
		return 0, nil, false
	}
	ref, ok := b.Left.(*VarRef)
	operand := b.Right
	if !ok {
		ref, ok = b.Right.(*VarRef)
		operand = b.Left
	}
	if !ok {
		return 0, nil, false
	}
	key := ref.Lower
	if key == "" {
		key = strings.ToLower(ref.Name)
	}
	pos, found := colIndex[key]
	if !found || pos < 0 || pos >= len(table.Cols) {
		return 0, nil, false
	}
	if lit, ok := operand.(*Literal); ok {
		return pos, lit.Val, true
	}
	literal, ok := signedNumericLiteral(operand)
	if !ok {
		return 0, nil, false
	}
	value, ok := signedIntegerKey(literal)
	if !ok {
		return 0, nil, false
	}
	constraint := table.Cols[pos].Constraint
	if constraint != storage.PrimaryKey && constraint != storage.Unique {
		return 0, nil, false
	}
	var index *constraintIndexEntry
	if warmOnly {
		index = currentConstraintIndex(table, pos)
	} else {
		index = getConstraintIndex(table, pos)
	}
	if index == nil || index.nonIntegerRows != 0 {
		return 0, nil, false
	}
	return pos, value, true
}

// collectConstraintEqualityTerms extends literal equality to signed integral
// operands only when the maintained key cache proves integer/NULL storage.
// Cold DELETE deliberately keeps its existing scan strategy instead of building
// a full key map solely for a deletion. No table-version profile scan is needed.
func collectConstraintEqualityTerms(expr Expr, table *storage.Table, colIndex map[string]int, out map[int]any, warmOnly bool) int {
	b, ok := expr.(*Binary)
	if !ok {
		return 0
	}
	if b.Op == "AND" {
		return collectConstraintEqualityTerms(b.Left, table, colIndex, out, warmOnly) + collectConstraintEqualityTerms(b.Right, table, colIndex, out, warmOnly)
	}
	if count := collectEqualityTerms(expr, colIndex, out); count != 0 {
		return count
	}
	if b.Op != "=" {
		return 0
	}
	ref, ok := b.Left.(*VarRef)
	operand := b.Right
	if !ok {
		ref, ok = b.Right.(*VarRef)
		operand = b.Left
	}
	if !ok {
		return 0
	}
	literal, ok := signedNumericLiteral(operand)
	if !ok {
		return 0
	}
	value, ok := signedIntegerKey(literal)
	if !ok {
		return 0
	}
	pos, found := colIndex[ref.Lower]
	if !found || pos < 0 || pos >= len(table.Cols) {
		return 0
	}
	constraint := table.Cols[pos].Constraint
	if constraint != storage.PrimaryKey && constraint != storage.Unique {
		return 0
	}
	var index *constraintIndexEntry
	if warmOnly {
		index = currentConstraintIndex(table, pos)
	} else {
		index = getConstraintIndex(table, pos)
	}
	if index == nil || index.nonIntegerRows != 0 {
		return 0
	}
	out[pos] = value
	return 1
}

// lookupConstraintIndexRows returns every bucket that rawEqual could consider
// equal to value. The constraint hash map keeps int, int64, and float64 as
// separate Go keys, while SQL equality deliberately treats their numerically
// equal values as identical. Merging at most three buckets preserves that SQL
// behavior without falling back to a full scan.
func lookupConstraintIndexRows(index *constraintIndexEntry, value any) []int {
	return lookupConstraintIndexRowsInto(index, value, nil)
}

func lookupConstraintIndexRowsInto(index *constraintIndexEntry, value any, dst []int) []int {
	if index == nil {
		return nil
	}
	rows := dst[:0]
	if cap(rows) == 0 {
		var stack [8]int
		rows = stack[:0]
	}
	buckets := 0
	add := func(v any) {
		var ok bool
		if rows, ok = index.appendRows(rows, comparableKeyPart(v)); ok {
			buckets++
		}
	}
	add(value)
	switch v := value.(type) {
	case int:
		add(int64(v))
		add(float64(v))
	case int64:
		if int64(int(v)) == v {
			add(int(v))
		}
		add(float64(v))
	case float64:
		if !math.IsNaN(v) {
			if float64(int(v)) == v {
				add(int(v))
			}
			if float64(int64(v)) == v {
				add(int64(v))
			}
		}
	}
	if len(rows) == 0 {
		return nil
	}
	if cap(dst) >= len(rows) {
		if buckets > 1 {
			sort.Ints(rows)
		}
		return rows
	}
	out := append(make([]int, 0, len(rows)), rows...)
	if buckets > 1 {
		sort.Ints(out) // preserve the observable table-scan order
	}
	return out
}

func isNumericSQLValue(value any) bool {
	switch value.(type) {
	case int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return true
	default:
		return false
	}
}

func numericSecondaryIndexSeekSafe(table *storage.Table, colPos int, value any) bool {
	if table == nil || colPos < 0 || colPos >= len(table.Cols) {
		return false
	}
	// ModePagedIndex supplies schema-only metadata. SQL comparison treats an
	// int and a float such as 1 and 1.0 as equal, while durable index keys keep
	// their storage representations distinct. Permit only literal forms whose
	// declared write coercion gives one canonical representation; all other
	// forms fall through to the compatible loaded-table path.
	if len(table.Rows) == 0 {
		return numericPagedIndexSeekSafe(table.Cols[colPos], value)
	}

	// An integer literal against a column holding no float64 cannot be shadowed
	// by a differently encoded row: anything comparing equal must itself be an
	// integer, and int and int64 encode identically. That verdict comes from a
	// per-(table, version) column summary, so repeated lookups do not re-scan
	// the table — see index_seek_safety.go for why this path exists.
	if isIntegerSQLValue(value) && !numericColumnHasFloat(table, colPos) {
		return true
	}

	// Everything else keeps the exact per-value check. A float literal needs it:
	// -0.0 and 0.0 compare equal but encode differently, so no column-level
	// summary can prove a float seek sound.
	for _, row := range table.Rows {
		if colPos >= len(row) || !isNumericSQLValue(row[colPos]) {
			continue
		}
		cmp, err := compare(row[colPos], value)
		if err != nil || cmp != 0 {
			continue
		}
		if !storage.CanonicalIndexValueEqual(row[colPos], value) {
			return false
		}
	}
	return true
}

func numericPagedIndexSeekSafe(col storage.Column, value any) bool {
	switch col.Affinity {
	case storage.AffinityInteger:
		return numericIntegerStorageSeekSafe(value)
	case storage.AffinityReal:
		return numericRealStorageSeekSafe(value)
	}
	switch col.Type {
	case storage.IntType:
		return numericIntegerStorageSeekSafe(value)
	case storage.FloatType:
		return numericRealStorageSeekSafe(value)
	default:
		// Types such as FLOAT64 intentionally retain their caller-provided
		// representation today, so metadata cannot safely choose one key.
		return false
	}
}

// numericIntegerStorageSeekSafe accepts forms that cannot be numerically
// equal to a differently encoded integer key. Integral floats are excluded:
// 1.0 compares equal to an integer 1 but has a distinct durable key.
func numericIntegerStorageSeekSafe(value any) bool {
	switch v := value.(type) {
	case int, int64:
		return true
	case float64:
		return !math.IsNaN(v) && math.Trunc(v) != v
	default:
		return false
	}
}

// numericRealStorageSeekSafe accepts normal finite, non-zero float literals.
// Integer literals and signed zero can compare equal to a distinct integer or
// opposite-sign floating representation, respectively.
func numericRealStorageSeekSafe(value any) bool {
	v, ok := value.(float64)
	return ok && !math.IsNaN(v) && v != 0
}

func preferSecondaryIndex(candidate *storage.SecondaryIndex, candidatePrefix int, candidateEstimate float64, current *storage.SecondaryIndex, currentPrefix int, currentEstimate float64) bool {
	if candidateEstimate != currentEstimate {
		return candidateEstimate < currentEstimate
	}
	if candidatePrefix != currentPrefix {
		return candidatePrefix > currentPrefix
	}
	if candidate.Unique != current.Unique {
		return candidate.Unique
	}
	return strings.ToLower(candidate.Name) < strings.ToLower(current.Name)
}

func estimateSecondaryIndexRows(table *storage.Table, index *storage.SecondaryIndex, prefixLen int) float64 {
	if stats := table.Stats; stats != nil && !stats.Stale && stats.RowCount > 0 {
		estimate := float64(stats.RowCount)
		for _, column := range index.Columns[:prefixLen] {
			columnStats, ok := stats.Columns[strings.ToLower(column)]
			if !ok || columnStats.DistinctCount == 0 {
				// A conservative default is preferable to claiming a selective
				// lookup when a plugin type has no meaningful cardinality data.
				estimate *= 0.1
				continue
			}
			estimate /= float64(columnStats.DistinctCount)
		}
		if estimate < 1 {
			return 1
		}
		return estimate
	}
	// Without fresh stats, preserve the historical behavior (longest prefix)
	// but keep it deterministic by assigning each same-prefix index the same
	// estimate. The name tie-breaker above then makes EXPLAIN reproducible.
	return float64(len(table.Rows) + len(index.Columns) - prefixLen)
}

func collectEqualityTerms(expr Expr, colIndex map[string]int, out map[int]any) int {
	b, ok := expr.(*Binary)
	if !ok {
		return 0
	}
	if b.Op == "AND" {
		return collectEqualityTerms(b.Left, colIndex, out) + collectEqualityTerms(b.Right, colIndex, out)
	}
	if b.Op != "=" {
		return 0
	}
	if pos, value, found := literalEqualityTerm(b, colIndex); found {
		out[pos] = value
		return 1
	}
	return 0
}

func literalEqualityTerm(b *Binary, colIndex map[string]int) (int, any, bool) {
	ref, _ := b.Left.(*VarRef)
	literal, _ := b.Right.(*Literal)
	if ref == nil || literal == nil {
		ref, _ = b.Right.(*VarRef)
		literal, _ = b.Left.(*Literal)
		if ref == nil || literal == nil {
			return 0, nil, false
		}
	}
	pos, found := colIndex[ref.Lower]
	return pos, literal.Val, found
}

// signedNumericLiteral returns the value unary evaluation produces for a
// sign applied to a numeric literal: an exact integer for integer literals
// (REAL only for -(-2^63)), float64 for REAL literals. Plans must use the
// evaluator's value so index seeks and scans agree. Bound operands are read
// afresh by index selection each execution.
func signedNumericLiteral(expr Expr) (any, bool) {
	u, ok := expr.(*Unary)
	if !ok || (u.Op != "+" && u.Op != "-") {
		return nil, false
	}
	lit, ok := u.Expr.(*Literal)
	if !ok {
		return nil, false
	}
	return unaryNumeric(u.Op, lit.Val)
}

// signedIntegerKey converts a signed literal into an exact integer seek key.
// Integers are exact at any magnitude. A REAL qualifies only when it is
// integral and inside ±2^53, where distinct integers cannot round to it.
func signedIntegerKey(value any) (int64, bool) {
	if i, ok := integerOperand(value); ok {
		return i, true
	}
	f, ok := value.(float64)
	if !ok || !(f > -0x1p53 && f < 0x1p53) || math.Trunc(f) != f {
		return 0, false
	}
	return int64(f), true
}

// collectSecondaryEqualityTerms adds signed numeric operands only for loaded
// integer/NULL columns. Other representations keep the generic comparison path:
// it can differ from literal filters for decimals, NaN and incomparable values.
func collectSecondaryEqualityTerms(expr Expr, table *storage.Table, colIndex map[string]int, out map[int]any) int {
	b, ok := expr.(*Binary)
	if !ok {
		return 0
	}
	if b.Op == "AND" {
		return collectSecondaryEqualityTerms(b.Left, table, colIndex, out) + collectSecondaryEqualityTerms(b.Right, table, colIndex, out)
	}
	if count := collectEqualityTerms(expr, colIndex, out); count != 0 {
		return count
	}
	if b.Op != "=" || len(table.Rows) == 0 {
		return 0
	}
	ref, ok := b.Left.(*VarRef)
	operand := b.Right
	if !ok {
		ref, ok = b.Right.(*VarRef)
		operand = b.Left
	}
	if !ok {
		return 0
	}
	literal, ok := signedNumericLiteral(operand)
	if !ok {
		return 0
	}
	// Distinct integers can round to the same REAL beyond ±2^53; see
	// signedIntegerKey.
	value, ok := signedIntegerKey(literal)
	if !ok {
		return 0
	}
	pos, found := colIndex[ref.Lower]
	if !found || !numericColumnIsIntegerOrNull(table, pos) {
		return 0
	}
	out[pos] = value
	return 1
}

func projectionsCoveredByIndex(projs []simpleProjection, idx *storage.SecondaryIndex, table *storage.Table) bool {
	covered := make(map[int]struct{}, len(idx.Columns))
	for _, column := range idx.Columns {
		if pos, err := table.ColIndex(column); err == nil {
			covered[pos] = struct{}{}
		}
	}
	for _, proj := range projs {
		if proj.colIdx < 0 {
			return false
		}
		if _, ok := covered[proj.colIdx]; !ok {
			return false
		}
	}
	return true
}

func isCatalogViewSource(env ExecEnv, name string) bool {
	if name == "" {
		return false
	}
	schema, objectName := splitObjectName(name)
	if _, ok := env.db.Catalog().GetView(schema, objectName); ok {
		return true
	}
	if _, ok := env.db.Catalog().GetMaterializedView(schema, objectName); ok {
		return true
	}
	return false
}

func simpleSelectEligible(s *Select) bool {
	// Plain DISTINCT is handled by executeSimpleSelectDistinctFastPath, which
	// dedupes on projected values before materializing a Row map. DISTINCT ON
	// keeps its general-path implementation: its "first row per key" result
	// depends on ORDER BY, which the raw distinct path deliberately declines.
	if len(s.DistinctOn) > 0 || len(s.CTEs) > 0 || len(s.Joins) > 0 ||
		len(s.GroupBy) > 0 || s.Having != nil || s.Union != nil || s.reshapesRows() ||
		s.From.Table == "" || s.From.Subquery != nil || s.From.TableFunc != nil {
		return false
	}
	if isCatalogOrSysTableRef(s.From.Table) {
		return false
	}
	if isSQLiteSchemaTable(s.From.Table) {
		return false
	}
	return !anyAggInSelect(s.Projs) && !anyWindowInSelect(s.Projs)
}
