package engine

import (
	"fmt"
	"runtime"
	"strings"
)

func executeExplain(env ExecEnv, s *Explain) (*ResultSet, error) {
	rows := make([]Row, 0, 8)
	addExplainStep(&rows, "PLAN", statementName(s.Statement))
	cols := []string{"step", "operation", "detail"}
	if s.Analyze {
		// EXPLAIN itself intentionally needs no object permission because it
		// only describes a plan. ANALYZE executes the wrapped statement, so
		// enforce that statement's permission explicitly before dispatching it.
		if err := checkPermission(env.ctx, env.db, s.Statement); err != nil {
			return nil, err
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		profile := newQueryProfile()
		env.profile, env.profileParent = profile, 0
		env, phase := startQueryPhase(env, "EXECUTE", statementName(s.Statement))
		executionEnv := env
		if _, selectStatement := s.Statement.(*Select); !selectStatement {
			// Go procedure handlers may issue concurrent nested reads. Detailed
			// spans describe the synchronous SELECT executor; other statements
			// retain a single execution total, including their nested work.
			executionEnv.profile, executionEnv.profileParent = nil, 0
		}
		// Execute already holds this statement's content lock. Re-entering it
		// for a mutating inner statement would try to take a write lock while
		// this goroutine still holds the outer lock and deadlock. execStmt
		// intentionally shares the outer lock, rollback snapshot, audit entry,
		// and statement WAL transaction instead.
		rs, err := execStmt(executionEnv, s.Statement)
		actualRows := 0
		if rs != nil {
			actualRows = len(rs.Rows)
		}
		phase.finish(int64(actualRows))
		runtime.ReadMemStats(&after)
		if err != nil {
			return nil, err
		}
		// Planning for display can populate caches and choose index rows. Do it
		// after execution so the analyzer does not warm the query it measures.
		env.profile, env.profileParent = nil, 0
		explainStatement(env, &rows, s.Statement)
		profile.appendRows(&rows)
		elapsed := profile.nodes[0].total
		addExplainStep(&rows, "ANALYZE", fmt.Sprintf("actual rows=%d time=%s allocations=%d allocated_bytes=%d allocation_scope=process", actualRows, elapsed, after.Mallocs-before.Mallocs, after.TotalAlloc-before.TotalAlloc))
		cols = append(cols, "parent_step", "calls", "actual_rows", "total_ns", "self_ns", "percent", "bottleneck")
	} else {
		explainStatement(env, &rows, s.Statement)
	}
	if s.QueryPlan {
		// Preserve tinySQL's plan details. The first step is the statement
		// root, all other operations are its children in execution order.
		for i, row := range rows {
			parent := 1
			if i == 0 {
				parent = 0
			}
			rows[i] = Row{"id": i + 1, "parent": parent, "notused": 0, "detail": fmt.Sprintf("%s %s", row["operation"], row["detail"])}
		}
		return &ResultSet{Cols: []string{"id", "parent", "notused", "detail"}, Rows: rows}, nil
	}
	for i, row := range rows {
		row["step"] = i + 1
	}
	return &ResultSet{Cols: cols, Rows: rows}, nil
}

func explainStatement(env ExecEnv, rows *[]Row, stmt Statement) {
	switch q := stmt.(type) {
	case *Select:
		explainSelect(env, rows, q, "")
	case *Insert:
		addExplainStep(rows, statementName(q), q.Table)
		if len(q.Returning) > 0 {
			addExplainStep(rows, "RETURNING", fmt.Sprintf("%d projection(s)", len(q.Returning)))
		}
	case *FlushInserts:
		addExplainStep(rows, "FLUSH INSERTS", q.Table)
	case *DiscardInserts:
		addExplainStep(rows, "DISCARD INSERTS", q.Table)
	case *Update:
		addExplainStep(rows, "UPDATE", q.Table)
		addExplainStep(rows, "SET", fmt.Sprintf("%d column(s)", len(q.Sets)))
		if q.Where != nil {
			addExplainStep(rows, "FILTER", exprKind(q.Where))
		}
	case *Delete:
		addExplainStep(rows, "DELETE", q.Table)
		if q.Where != nil {
			addExplainStep(rows, "FILTER", exprKind(q.Where))
		}
	case *CreateView:
		addExplainStep(rows, "CREATE VIEW", q.Name)
		explainSelect(env, rows, q.Select, "view ")
	case *CreateMaterializedView:
		addExplainStep(rows, "CREATE MATERIALIZED VIEW", q.Name)
		if q.WithData {
			addExplainStep(rows, "MATERIALIZE", "with data")
		} else {
			addExplainStep(rows, "MATERIALIZE", "deferred")
		}
		if q.InvalidateOnChange {
			addExplainStep(rows, "INVALIDATE", "on base-object change")
		}
		explainSelect(env, rows, q.Select, "materialized view ")
	default:
		addExplainStep(rows, "EXECUTE", statementName(stmt))
	}
}

func explainSelect(env ExecEnv, rows *[]Row, sel *Select, prefix string) {
	if sel == nil {
		return
	}
	for _, cte := range sel.CTEs {
		detail := cte.Name
		if cte.Recursive {
			detail += " recursive"
		}
		addExplainStep(rows, "CTE", detail)
		explainSelect(env, rows, cte.Select, "cte ")
	}
	if sel.From.Table != "" || sel.From.Subquery != nil || sel.From.TableFunc != nil {
		batchAggregate := false
		var plan *simpleSelectPlan
		var ok bool
		var err error
		if !explainMaterializedSource(env, sel.From) {
			plan, ok, err = buildSimpleSelectPlan(env, sel)
			if err == nil && !ok {
				if aggregate, supported, aggErr := buildSimpleAggregatePlan(env, sel); aggErr == nil && supported {
					if aggregate.paged != nil {
						plan = aggregate.pagedAggregateSource(env.tenant)
						plan.estimatedRows, err = aggregate.pagedRowCount(env.tenant)
						ok = err == nil
					} else if index, found := planIntegerIndexAggregate(aggregate); found {
						plan = &simpleSelectPlan{scanType: "INDEX RANGE AGGREGATE", estimatedRows: 1, coveringIndex: !index.minimum && !index.maximum}
						index.describe(plan)
						ok = true
					} else {
						plan, err = buildSimpleAggregateSourcePlan(env.ctx, aggregate)
						ok = err == nil
						batchAggregate = ok && aggregateBatchEligible(aggregate, plan)
					}
				}
			}
		}
		if err == nil && ok {
			detail := fmt.Sprintf("table=%s scan=%s estimated_rows=%d", sel.From.Table, plan.scanType, plan.estimatedRows)
			if plan.indexName != "" {
				indexName := plan.indexName
				if indexName == compositePrimaryIndex {
					indexName = "PRIMARY"
				}
				var preds string
				if plan.indexPredicatesAreColumns {
					preds = strings.Join(plan.indexPredicates, " = ?, ") + " = ?"
				} else {
					preds = strings.Join(plan.indexPredicates, ", ")
				}
				if preds == "" && plan.scanType == "CONSTRAINT INDEX POINT SEEK" {
					preds = indexName + " = ?"
				}
				detail += fmt.Sprintf(" index=%s predicates=%s residual_filter=%t covering_index=%t", indexName, preds, plan.residualFilter, plan.coveringIndex)
			}
			addExplainStep(rows, plan.scanType, detail)
			if batchAggregate {
				addExplainStep(rows, "BATCH AGGREGATE", fmt.Sprintf("batch_size=%d runtime_scalar_fallback=true", aggregateBatchSize))
			}
		} else {
			explainFrom(env, rows, "SCAN", sel.From, prefix)
		}
	}
	for _, join := range sel.Joins {
		explainFrom(env, rows, join.Type.String(), join.Right, prefix)
		if join.On != nil {
			addExplainStep(rows, "JOIN FILTER", exprKind(join.On))
		}
	}
	if sel.Where != nil {
		addExplainStep(rows, "FILTER", exprKind(sel.Where))
	}
	if len(sel.GroupBy) > 0 {
		addExplainStep(rows, "GROUP", fmt.Sprintf("%d expression(s)", len(sel.GroupBy)))
	}
	if sel.Having != nil {
		addExplainStep(rows, "HAVING", exprKind(sel.Having))
	}
	if sel.Distinct {
		addExplainStep(rows, "DISTINCT", "all projected columns")
	}
	if len(sel.DistinctOn) > 0 {
		addExplainStep(rows, "DISTINCT ON", fmt.Sprintf("%d expression(s)", len(sel.DistinctOn)))
	}
	if len(sel.OrderBy) > 0 {
		addExplainStep(rows, "SORT", fmt.Sprintf("%d column(s)", len(sel.OrderBy)))
	}
	if sel.Limit != nil {
		addExplainStep(rows, "LIMIT", fmt.Sprintf("%d", *sel.Limit))
	}
	if sel.Offset != nil {
		addExplainStep(rows, "OFFSET", fmt.Sprintf("%d", *sel.Offset))
	}
	if sel.Union != nil {
		explainUnion(env, rows, sel.Union)
	}
	if len(sel.Projs) > 0 {
		addExplainStep(rows, "PROJECT", fmt.Sprintf("%d column(s)", len(sel.Projs)))
	}
}

// Building a materialized source plan may execute its refresh query. Rendering
// a plan must not refresh it, including when a cache expires during ANALYZE.
// Keep the metadata-only description, while preserving physical-table lookup
// precedence for callers that store a table with the same name as a view.
func explainMaterializedSource(env ExecEnv, from FromItem) bool {
	if from.Table == "" {
		return false
	}
	schema, name := splitObjectName(from.Table)
	if _, ok := env.db.Catalog().GetMaterializedView(schema, name); !ok {
		return false
	}
	_, err := env.db.Get(env.tenant, from.Table)
	return err != nil
}

func explainFrom(env ExecEnv, rows *[]Row, op string, from FromItem, prefix string) {
	if from.Subquery != nil {
		detail := strings.TrimSpace(prefix + "subquery")
		if from.Alias != "" {
			detail += " as " + from.Alias
		}
		addExplainStep(rows, op, detail)
		explainSelect(env, rows, from.Subquery, "derived ")
		return
	}
	if from.TableFunc != nil {
		detail := strings.TrimSpace(prefix + "function " + from.TableFunc.Name)
		if from.Alias != "" {
			detail += " as " + from.Alias
		}
		addExplainStep(rows, op, detail)
		return
	}
	detail := strings.TrimSpace(prefix + from.Table)
	if from.Alias != "" {
		detail += " as " + from.Alias
	}
	schema, name := splitObjectName(from.Table)
	if mv, ok := env.db.Catalog().GetMaterializedView(schema, name); ok {
		if mv.CacheTableName != "" {
			detail += " using cache " + mv.CacheTableName
		}
	}
	addExplainStep(rows, op, detail)
}

func explainUnion(env ExecEnv, rows *[]Row, union *UnionClause) {
	for u := union; u != nil; u = u.Next {
		addExplainStep(rows, u.Type.String(), "right input")
		explainSelect(env, rows, u.Right, "set ")
	}
}

func addExplainStep(rows *[]Row, op, detail string) {
	*rows = append(*rows, Row{
		"operation": op,
		"detail":    detail,
	})
}

func statementName(stmt Statement) string {
	switch s := stmt.(type) {
	case *Select:
		return "SELECT"
	case *Insert:
		if s.Cached {
			return "INSERT CACHED"
		}
		return "INSERT"
	case *FlushInserts:
		return "FLUSH INSERTS"
	case *DiscardInserts:
		return "DISCARD INSERTS"
	case *Update:
		return "UPDATE"
	case *Delete:
		return "DELETE"
	case *Analyze:
		return "ANALYZE"
	case *CreateTable:
		return "CREATE TABLE"
	case *CreateView:
		return "CREATE VIEW"
	case *CreateMaterializedView:
		return "CREATE MATERIALIZED VIEW"
	default:
		return fmt.Sprintf("%T", stmt)
	}
}

func exprKind(e Expr) string {
	switch ex := e.(type) {
	case *Binary:
		return ex.Op
	case *Unary:
		return ex.Op
	case *FuncCall:
		return ex.Name
	case *SubqueryExpr:
		return "SUBQUERY"
	case *CaseExpr:
		return "CASE"
	case *IsNull:
		if ex.Negate {
			return "IS NOT NULL"
		}
		return "IS NULL"
	case *InExpr:
		if ex.Negate {
			return "NOT IN"
		}
		return "IN LIST"
	case *ExistsExpr:
		return "EXISTS"
	case *LikeExpr:
		if ex.Negate {
			return "NOT LIKE"
		}
		if ex.CaseInsensitive {
			return "ILIKE"
		}
		if ex.GlobStyle {
			return "GLOB"
		}
		return "LIKE"
	case *RegexpExpr:
		if ex.Negate {
			return "NOT REGEXP"
		}
		if ex.SimilarTo {
			return "SIMILAR TO"
		}
		return "REGEXP"
	case *BetweenExpr:
		if ex.Negate {
			return "NOT BETWEEN"
		}
		return "BETWEEN"
	default:
		return fmt.Sprintf("%T", e)
	}
}
