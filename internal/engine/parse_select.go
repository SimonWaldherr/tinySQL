// Parsing SELECT: common table expressions, DISTINCT, the projection list,
// FROM, joins, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT/OFFSET, PIVOT and the
// set operations that combine two selects.
package engine

import (
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
)

func (p *Parser) parseWithClause() ([]CTE, error) {
	var ctes []CTE

	// Parse WITH clause if present
	if p.cur.Typ == tKeyword && p.cur.Val == "WITH" {
		// A nested WITH is parsed before its SELECT reaches the usual guard.
		if err := p.enterRecursion(); err != nil {
			return nil, err
		}
		defer p.exitRecursion()
		p.next()

		// WITH RECURSIVE permits self references in following CTEs. Whether a
		// particular CTE is recursive is determined after parsing its SELECT.
		recursiveAll := false
		if p.cur.Typ == tKeyword && p.cur.Val == "RECURSIVE" {
			recursiveAll = true
			p.next()
		}

		for {
			// Parse CTE name
			cteName := p.parseIdentLike()
			if cteName == "" {
				return nil, p.errf("expected CTE name")
			}

			// Optional column list: WITH cte(col1, col2) AS (...)
			var cteColumns []string
			if p.cur.Typ == tSymbol && p.cur.Val == "(" {
				// Consume and retain the aliases; they rename the CTE output.
				p.next()
				for {
					// accept identifier-like column names
					if p.cur.Typ != tIdent && p.cur.Typ != tKeyword {
						return nil, p.errf("expected column name in CTE column list")
					}
					cteColumns = append(cteColumns, p.cur.Val)
					p.next()
					if p.cur.Typ == tSymbol && p.cur.Val == "," {
						p.next()
						continue
					}
					break
				}
				if err := p.expectSymbol(")"); err != nil {
					return nil, err
				}
			}

			if err := p.expectKeyword("AS"); err != nil {
				return nil, err
			}

			if err := p.expectSymbol("("); err != nil {
				return nil, err
			}

			// Parse the SELECT statement for this CTE
			cteSelect, err := p.parseSelectWithCTE()
			if err != nil {
				return nil, err
			}

			if err := p.expectSymbol(")"); err != nil {
				return nil, err
			}

			ctes = append(ctes, CTE{
				Name:      cteName,
				Columns:   cteColumns,
				Select:    cteSelect,
				Recursive: recursiveAll && selectReferencesCTEName(cteSelect, cteName),
			})

			// Check for more CTEs
			if p.cur.Typ == tSymbol && p.cur.Val == "," {
				p.next()
				continue
			}
			break
		}
	}

	return ctes, nil
}

func (p *Parser) parseSelectWithCTE() (*Select, error) {
	ctes, err := p.parseWithClause()
	if err != nil {
		return nil, err
	}
	sel, err := p.parseSelect()
	if err != nil {
		return nil, err
	}
	sel.CTEs = ctes
	return sel, nil
}

// A leading WITH can supply an INSERT's SELECT source. Keep the resulting
// AST an ordinary Insert so authorization, rollback, bindings and WAL reuse
// the same execution paths as INSERT ... WITH ... SELECT.
func (p *Parser) parseWithStatement() (Statement, error) {
	ctes, err := p.parseWithClause()
	if err != nil {
		return nil, err
	}
	if p.cur.Val == "INSERT" {
		stmt, err := p.parseInsert()
		if err != nil {
			return nil, err
		}
		insert := stmt.(*Insert)
		if insert.Select == nil {
			return nil, p.errf("WITH before INSERT requires a SELECT source")
		}
		insert.Select.CTEs = append(ctes, insert.Select.CTEs...)
		return insert, nil
	}
	sel, err := p.parseSelect()
	if err != nil {
		return nil, err
	}
	sel.CTEs = ctes
	return sel, nil
}

// selectReferencesCTEName reports whether sel's FROM tree references name.
// It is intentionally structural: the parser needs only distinguish an
// actual self-reference from an ordinary CTE written under WITH RECURSIVE.
func selectReferencesCTEName(sel *Select, name string) bool {
	if sel == nil {
		return false
	}
	name = strings.ToLower(name)
	fromReferences := func(from FromItem) bool {
		if strings.EqualFold(from.Table, name) {
			return true
		}
		return from.Subquery != nil && selectReferencesCTEName(from.Subquery, name)
	}
	if fromReferences(sel.From) {
		return true
	}
	for _, join := range sel.Joins {
		if fromReferences(join.Right) {
			return true
		}
	}
	for union := sel.Union; union != nil; union = union.Next {
		if selectReferencesCTEName(union.Right, name) {
			return true
		}
	}
	return false
}

func (p *Parser) parseSelect() (*Select, error) {
	if err := p.enterRecursion(); err != nil {
		return nil, err
	}
	defer p.exitRecursion()

	// A compound SELECT owns its trailing ORDER BY/LIMIT/OFFSET clause.  Parse
	// all of its SELECT terms before that tail so an ORDER BY after
	// "... UNION SELECT ..." is attached to the compound result, not to the
	// final right-hand term.  Besides matching SQL's grammar, this keeps each
	// term independent and leaves parseUnionClause with a flat, left-to-right
	// chain rather than recursively nesting the rest of the compound query in
	// the first right-hand term.
	sel, err := p.parseSelectTerm()
	if err != nil {
		return nil, err
	}
	if err := p.parseUnionClause(sel); err != nil {
		return nil, err
	}
	if err := p.parseOrderByClause(sel); err != nil {
		return nil, err
	}
	if err := p.parseLimitOffset(sel); err != nil {
		return nil, err
	}
	return sel, nil
}

// parseSelectTerm parses one SELECT core within a compound SELECT.  It
// deliberately stops before UNION/EXCEPT/INTERSECT and the compound tail;
// parseSelect coordinates those clauses around one or more terms.
func (p *Parser) parseSelectTerm() (*Select, error) {
	if err := p.expectKeyword("SELECT"); err != nil {
		return nil, err
	}
	sel := &Select{
		simplePlanCache:              &simpleSelectPlanCache{},
		simpleJoinPlanCache:          &simpleJoinPlanCache{},
		simpleJoinAggregatePlanCache: &simpleJoinAggregatePlanCache{},
	}

	// Parse DISTINCT
	if err := p.parseDistinct(sel); err != nil {
		return nil, err
	}

	// Parse projection list
	if err := p.parseProjections(sel); err != nil {
		return nil, err
	}

	// Parse FROM
	if err := p.parseFromClause(sel); err != nil {
		return nil, err
	}

	if p.startsUnpivot() && (sel.From.Table != "" || sel.From.Subquery != nil || sel.From.TableFunc != nil) {
		if err := p.parseUnpivot(sel); err != nil {
			return nil, err
		}
	}

	// Parse JOINs
	if err := p.parseJoinClauses(sel); err != nil {
		return nil, err
	}

	// Parse WHERE
	if err := p.parseWhereClause(sel); err != nil {
		return nil, err
	}

	// Parse PIVOT
	if err := p.parsePivotClause(sel); err != nil {
		return nil, err
	}

	// Parse GROUP BY
	if err := p.parseGroupByClause(sel); err != nil {
		return nil, err
	}

	// Parse HAVING
	if err := p.parseHavingClause(sel); err != nil {
		return nil, err
	}
	return sel, nil
}

// parsePivotClause parses an optional
// "PIVOT (agg(expr) FOR col IN (v1 [AS a1], v2 [AS a2], ...))" clause.
func (p *Parser) parsePivotClause(sel *Select) error {
	if p.cur.Typ != tKeyword || p.cur.Val != "PIVOT" {
		return nil
	}
	p.next()
	if err := p.expectSymbol("("); err != nil {
		return err
	}

	if p.cur.Typ != tIdent && p.cur.Typ != tKeyword {
		return p.errf("expected aggregate function name in PIVOT")
	}
	aggFunc := strings.ToUpper(p.cur.Val)
	p.next()

	if err := p.expectSymbol("("); err != nil {
		return err
	}
	valueExpr, err := p.parseExpr()
	if err != nil {
		return err
	}
	if err := p.expectSymbol(")"); err != nil {
		return err
	}

	if err := p.expectKeyword("FOR"); err != nil {
		return err
	}
	pivotCol := p.parseIdentLike()
	if pivotCol == "" {
		return p.errf("expected column name after FOR in PIVOT")
	}

	if err := p.expectKeyword("IN"); err != nil {
		return err
	}
	if err := p.expectSymbol("("); err != nil {
		return err
	}
	var values []PivotValue
	for {
		ve, err := p.parseExpr()
		if err != nil {
			return err
		}
		alias := ""
		if p.cur.Typ == tKeyword && p.cur.Val == "AS" {
			p.next()
			alias = p.parseIdentLike()
			if alias == "" {
				return p.errf("expected alias after AS in PIVOT value list")
			}
		}
		values = append(values, PivotValue{Expr: ve, Alias: alias})
		if p.cur.Typ == tSymbol && p.cur.Val == "," {
			p.next()
			continue
		}
		break
	}
	if err := p.expectSymbol(")"); err != nil {
		return err
	}
	if len(values) == 0 {
		return p.errf("PIVOT IN (...) requires at least one value")
	}

	if err := p.expectSymbol(")"); err != nil {
		return err
	}

	sel.Pivot = &PivotClause{
		AggFunc:   aggFunc,
		ValueExpr: valueExpr,
		PivotCol:  pivotCol,
		Values:    values,
	}
	return nil
}

func (p *Parser) parseDistinct(sel *Select) error {
	if p.cur.Typ == tKeyword && p.cur.Val == "DISTINCT" {
		p.next()
		// Check for DISTINCT ON (expr, ...)
		if p.cur.Typ == tKeyword && p.cur.Val == "ON" {
			p.next()
			if err := p.expectSymbol("("); err != nil {
				return err
			}
			var exprs []Expr
			for {
				e, err := p.parseExpr()
				if err != nil {
					return err
				}
				exprs = append(exprs, e)
				if p.cur.Typ == tSymbol && p.cur.Val == "," {
					p.next()
					continue
				}
				break
			}
			if err := p.expectSymbol(")"); err != nil {
				return err
			}
			sel.DistinctOn = exprs
			// Also mark generic Distinct true for compatibility
			sel.Distinct = true
			return nil
		}
		sel.Distinct = true
	}
	return nil
}

func (p *Parser) parseProjections(sel *Select) error {
	if p.cur.Typ == tSymbol && p.cur.Val == "*" {
		p.next()
		sel.Projs = append(sel.Projs, SelectItem{Star: true})
		return nil
	}

	for {
		e, err := p.parseExpr()
		if err != nil {
			return err
		}
		alias := ""
		if p.cur.Typ == tKeyword && p.cur.Val == "AS" {
			p.next()
			alias = p.parseIdentLike()
			if alias == "" {
				return p.errf("expected alias")
			}
		} else if p.cur.Typ == tIdent {
			alias = p.cur.Val
			p.next()
		}
		sel.Projs = append(sel.Projs, SelectItem{Expr: e, Alias: alias})
		if p.cur.Typ == tSymbol && p.cur.Val == "," {
			p.next()
			continue
		}
		break
	}
	return nil
}

func (p *Parser) parseFromClause(sel *Select) error {
	// FROM is now optional (like MSSQL)
	if p.cur.Typ != tKeyword || p.cur.Val != "FROM" {
		// No FROM clause - this is allowed for expressions like SELECT NOW(), SELECT 1+1, etc.
		return nil
	}

	p.next() // consume FROM keyword
	var err error
	sel.From, err = p.parseFromItem("FROM")
	return err
}

func (p *Parser) parseFromItem(clause string) (FromItem, error) {
	if p.cur.Typ == tSymbol && p.cur.Val == "(" {
		p.next()
		subSel, err := p.parseSelect()
		if err != nil {
			return FromItem{}, err
		}
		if p.cur.Typ != tSymbol || p.cur.Val != ")" {
			return FromItem{}, p.errf("expected ) after subselect in %s", clause)
		}
		p.next()
		alias, err := p.parseRequiredAlias("expected alias after AS for subselect", "expected alias for subselect in "+clause)
		if err != nil {
			return FromItem{}, err
		}
		return FromItem{Subquery: subSel, Alias: alias}, nil
	}
	from := p.parseQualifiedIdentLike()
	if from == "" {
		return FromItem{}, p.errf("expected table or table-valued function")
	}

	var tableFunc *TableFuncCall
	if p.cur.Typ == tSymbol && p.cur.Val == "(" {
		fcExpr, err := p.parseFuncCallWithName(from)
		if err != nil {
			return FromItem{}, err
		}
		fc, ok := fcExpr.(*FuncCall)
		if !ok {
			return FromItem{}, p.errf("internal: expected FuncCall for table function %q", from)
		}
		if fc.Over != nil {
			return FromItem{}, p.errf("OVER clause not allowed for table-valued functions in %s", clause)
		}
		tableFunc = &TableFuncCall{Name: from, Args: fc.Args}
	}

	alias, err := p.parseOptionalAlias(from, "expected alias")
	if err != nil {
		return FromItem{}, err
	}
	if tableFunc != nil {
		tableFunc.Alias = alias
		return FromItem{TableFunc: tableFunc, Alias: alias}, nil
	}
	return FromItem{Table: from, Alias: alias}, nil
}

func (p *Parser) parseRequiredAlias(asMsg, missingMsg string) (string, error) {
	if p.cur.Typ == tKeyword && p.cur.Val == "AS" {
		p.next()
		alias := p.parseIdentLike()
		if alias == "" {
			return "", p.errf("%s", asMsg)
		}
		return alias, nil
	}
	if p.cur.Typ == tIdent {
		alias := p.cur.Val
		p.next()
		return alias, nil
	}
	return "", p.errf("%s", missingMsg)
}

func (p *Parser) parseOptionalAlias(defaultAlias, asMsg string) (string, error) {
	alias := defaultAlias
	if p.startsUnpivot() || p.startsInnerJoin() {
		return alias, nil
	}
	if p.cur.Typ == tKeyword && p.cur.Val == "AS" {
		p.next()
		alias = p.parseIdentLike()
		if alias == "" {
			return "", p.errf("%s", asMsg)
		}
		return alias, nil
	}
	if p.cur.Typ == tIdent {
		alias = p.cur.Val
		p.next()
	}
	return alias, nil
}

func (p *Parser) startsInnerJoin() bool {
	return p.contextualWord(p.cur, "INNER") && p.peek.Typ == tKeyword && p.peek.Val == "JOIN"
}
func (p *Parser) parseJoinClauses(sel *Select) error {
	for p.cur.Typ == tKeyword || p.startsInnerJoin() {
		if p.startsInnerJoin() {
			p.next()
		}
		var joinType JoinType
		switch p.cur.Val {
		case "JOIN":
			p.next()
			joinType = JoinInner
		case "LEFT", "RIGHT", "FULL":
			switch p.cur.Val {
			case "LEFT":
				joinType = JoinLeft
			case "RIGHT":
				joinType = JoinRight
			case "FULL":
				joinType = JoinFull
			}
			p.next()
			if p.cur.Typ == tKeyword && p.cur.Val == "OUTER" {
				p.next()
			}
			if err := p.expectKeyword("JOIN"); err != nil {
				return err
			}
		case "CROSS":
			p.next()
			joinType = JoinCross
			if p.consumeApply() {
				joinType = JoinCrossApply
			} else if err := p.expectKeyword("JOIN"); err != nil {
				return err
			}
		case "OUTER":
			p.next()
			if !p.consumeApply() {
				return p.errf("expected APPLY after OUTER")
			}
			joinType = JoinOuterApply
		default:
			return nil
		}

		apply := joinType == JoinCrossApply || joinType == JoinOuterApply
		clause := "JOIN"
		if apply {
			clause = "APPLY"
		}
		right, err := p.parseFromItem(clause)
		if err != nil {
			return err
		}
		join := JoinClause{Type: joinType, Right: right}
		if !apply && joinType != JoinCross {
			if err := p.expectKeyword("ON"); err != nil {
				return err
			}
			join.On, err = p.parseExpr()
			if err != nil {
				return err
			}
		}
		sel.Joins = append(sel.Joins, join)
	}
	return nil
}

// APPLY remains usable as an unquoted identifier or alias elsewhere.
func (p *Parser) consumeApply() bool {
	if p.cur.Typ != tIdent || !strings.EqualFold(p.cur.Val, "APPLY") || p.lx.s[p.cur.Pos] == '"' {
		return false
	}
	p.next()
	return true
}

func (p *Parser) parseWhereClause(sel *Select) error {
	if p.cur.Typ == tKeyword && p.cur.Val == "WHERE" {
		p.next()
		e, err := p.parseExpr()
		if err != nil {
			return err
		}
		sel.Where = e
	}
	return nil
}

func (p *Parser) parseGroupByClause(sel *Select) error {
	if p.cur.Typ == tKeyword && p.cur.Val == "GROUP" {
		p.next()
		if err := p.expectKeyword("BY"); err != nil {
			return err
		}
		for {
			expr, err := p.parseExpr()
			if err != nil {
				return err
			}
			sel.GroupBy = append(sel.GroupBy, expr)
			if p.cur.Typ == tSymbol && p.cur.Val == "," {
				p.next()
				continue
			}
			break
		}
	}
	return nil
}

func (p *Parser) parseHavingClause(sel *Select) error {
	if p.cur.Typ == tKeyword && p.cur.Val == "HAVING" {
		p.next()
		e, err := p.parseExpr()
		if err != nil {
			return err
		}
		sel.Having = e
	}
	return nil
}

func (p *Parser) parseOrderByClause(sel *Select) error {
	if p.cur.Typ == tKeyword && p.cur.Val == "ORDER" {
		p.next()
		if err := p.expectKeyword("BY"); err != nil {
			return err
		}
		for {
			var col string
			switch {
			case p.cur.Typ == tNumber:
				var err error
				col, err = p.parseOrderByOrdinal(sel)
				if err != nil {
					return err
				}
			case (p.cur.Typ == tIdent || p.cur.Typ == tKeyword) && p.peek.Typ == tSymbol && p.peek.Val == "(":
				expr, err := p.parseExpr()
				if err != nil {
					return err
				}
				var ok bool
				col, ok = orderByProjectionName(sel, expr)
				if !ok {
					return p.errf("ORDER BY expression must appear in the SELECT list or have an alias")
				}
			default:
				var err error
				col, err = p.parseQualifiedColumnName()
				if err != nil {
					return err
				}
			}
			item := OrderItem{Col: col}
			if p.constraintWord() == "COLLATE" {
				p.next()
				if !strings.EqualFold(p.parseIdentLike(), "NOCASE") {
					return p.errf("ORDER BY supports only COLLATE NOCASE")
				}
				item.NoCase = true
			}
			item, err := p.parseOrderDirection(item)
			if err != nil {
				return err
			}
			sel.OrderBy = append(sel.OrderBy, item)
			if p.cur.Typ == tSymbol && p.cur.Val == "," {
				p.next()
				continue
			}
			break
		}
	}
	return nil
}

func (p *Parser) parseOrderDirection(item OrderItem) (OrderItem, error) {
	if p.cur.Typ == tKeyword && (p.cur.Val == "ASC" || p.cur.Val == "DESC") {
		item.Desc = p.cur.Val == "DESC"
		p.next()
	}
	if p.cur.Typ == tKeyword && p.cur.Val == "NULLS" {
		p.next()
		switch {
		case p.cur.Typ == tKeyword && p.cur.Val == "FIRST":
			item.Nulls = NullsFirst
		case p.cur.Typ == tKeyword && p.cur.Val == "LAST":
			item.Nulls = NullsLast
		default:
			return OrderItem{}, p.errf("expected FIRST or LAST after NULLS")
		}
		p.next()
	}
	return item, nil
}

// orderByProjectionName resolves a function/expression used in ORDER BY to
// the output column produced by the matching SELECT item. Sorting happens
// after projection in this executor, so an expression must be present in the
// projection list (typically with an alias such as COUNT(*) AS total).
func orderByProjectionName(sel *Select, expr Expr) (string, bool) {
	for i, item := range sel.Projs {
		if item.Star || !reflect.DeepEqual(item.Expr, expr) {
			continue
		}
		return projectionOutputName(item, i), true
	}
	return "", false
}

// projectionOutputName is the column name a SELECT item contributes to the
// result set. Sorting resolves an OrderItem by name, so ORDER BY has to agree
// with projection on this rule exactly.
func projectionOutputName(item SelectItem, i int) string {
	if item.Alias != "" {
		return item.Alias
	}
	if ref, ok := item.Expr.(*VarRef); ok {
		return ref.Name
	}
	return fmt.Sprintf("col_%d", i)
}

// parseOrderByOrdinal resolves the SQL positional form, ORDER BY 2, to the name
// of the second SELECT item. The ordinal is 1-based and addresses the output
// column list, not the source table.
//
// A star anywhere at or before the ordinal makes the mapping unresolvable here:
// the parser does not know a table's width, so it cannot tell which output
// column "2" is once * has expanded. Those queries are rejected rather than
// silently sorted by the wrong column.
func (p *Parser) parseOrderByOrdinal(sel *Select) (string, error) {
	tok := p.cur
	f, err := strconv.ParseFloat(tok.Val, 64)
	if err != nil {
		return "", p.errf("ORDER BY position %q is not a number", tok.Val)
	}
	if f != math.Trunc(f) {
		return "", p.errf("ORDER BY position must be a whole number, got %s", tok.Val)
	}
	n := int(f)
	if n < 1 || n > len(sel.Projs) {
		return "", p.errf("ORDER BY position %d is out of range, the SELECT list has %d columns", n, len(sel.Projs))
	}
	for i := 0; i < n; i++ {
		if sel.Projs[i].Star {
			return "", p.errf("ORDER BY position %d cannot be resolved through *, name the column instead", n)
		}
	}
	p.next()
	return projectionOutputName(sel.Projs[n-1], n-1), nil
}

func (p *Parser) parseLimitOffset(sel *Select) error {
	limitSpecified := false
	if p.cur.Typ == tKeyword && p.cur.Val == "LIMIT" {
		limitSpecified = true
		p.next()
		n, err := p.parseLimitOffsetValue("LIMIT")
		if err != nil {
			return err
		}
		sel.Limit = n
	}
	if p.cur.Typ == tKeyword && p.cur.Val == "OFFSET" {
		p.next()
		n, err := p.parseLimitOffsetValue("OFFSET")
		if err != nil {
			return err
		}
		sel.Offset = n
	}
	// SQL:2008 permits singular ROW as well as ROWS, and a FETCH without
	// an explicit count requests one row.
	if p.cur.Typ == tKeyword && (p.cur.Val == "ROW" || p.cur.Val == "ROWS") && sel.Offset != nil {
		p.next()
	}
	if p.cur.Typ == tKeyword && p.cur.Val == "FETCH" {
		if limitSpecified {
			return p.errf("LIMIT and FETCH cannot be combined")
		}
		p.next()
		if p.cur.Typ != tKeyword || (p.cur.Val != "FIRST" && p.cur.Val != "NEXT") {
			return p.errf("expected FIRST or NEXT after FETCH")
		}
		p.next()
		n := 1
		if p.cur.Typ != tKeyword || (p.cur.Val != "ROW" && p.cur.Val != "ROWS") {
			count, err := p.parseLimitOffsetValue("FETCH")
			if err != nil {
				return err
			}
			n = *count
		}
		sel.Limit = &n
		if p.cur.Typ != tKeyword || (p.cur.Val != "ROW" && p.cur.Val != "ROWS") {
			return p.errf("expected ROW or ROWS after FETCH count")
		}
		p.next()
		if err := p.expectKeyword("ONLY"); err != nil {
			return err
		}
	}
	return nil
}

// parseLimitOffsetValue parses a LIMIT/OFFSET/FETCH value: either the
// "ALL" for LIMIT (no limit — returns nil, nil), or a constant integer
// expression evaluated immediately (LIMIT/OFFSET are resolved before
// execution, not per-row), e.g. a bare literal or arithmetic like "2 + 3".
// Non-constant expressions (column references, subqueries) are rejected
// with a clear error.
func (p *Parser) parseLimitOffsetValue(clause string) (*int, error) {
	if p.cur.Typ == tKeyword && p.cur.Val == "ALL" {
		if clause != "LIMIT" {
			return nil, p.errf("%s expects a non-negative integer, not ALL", clause)
		}
		p.next()
		return nil, nil
	}
	expr, err := p.parseAddSub()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", clause, err)
	}
	val, err := evalExpr(ExecEnv{}, expr, Row{})
	if err != nil {
		return nil, fmt.Errorf("%s must be a constant expression: %w", clause, err)
	}
	// Preserve engine integers exactly. Converting through float64 rounds
	// values above 2^53 and can even reject a valid MaxInt as an overflow.
	if i, ok := integerOperand(val); ok {
		if i < 0 {
			return nil, fmt.Errorf("%s must be non-negative, got %d", clause, i)
		}
		if i > int64(math.MaxInt) {
			return nil, fmt.Errorf("%s exceeds the maximum supported integer", clause)
		}
		n := int(i)
		return &n, nil
	}
	f, ok := numeric(val)
	if !ok {
		return nil, fmt.Errorf("%s expects an integer, got %T", clause, val)
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
		return nil, fmt.Errorf("%s expects an integer, got %v", clause, f)
	}
	if f < 0 {
		return nil, fmt.Errorf("%s must be non-negative, got %v", clause, f)
	}
	// Use the exclusive power-of-two bound: float64(MaxInt) rounds up on
	// 64-bit hosts, so comparing against it with '>' admits an overflow.
	if f >= math.Ldexp(1, strconv.IntSize-1) {
		return nil, fmt.Errorf("%s exceeds the maximum supported integer", clause)
	}
	n := int(f)
	return &n, nil
}

func (p *Parser) parseUnionClause(sel *Select) error {
	for p.cur.Typ == tKeyword && (p.cur.Val == "UNION" || p.cur.Val == "EXCEPT" || p.cur.Val == "INTERSECT") {
		unionType := UnionDistinct
		switch p.cur.Val {
		case "UNION":
			p.next()
			if p.cur.Typ == tKeyword && p.cur.Val == "ALL" {
				unionType = UnionAll
				p.next()
			}
		case "EXCEPT":
			unionType = Except
			p.next()
		case "INTERSECT":
			unionType = Intersect
			p.next()
		}

		// Parse only a single SELECT term.  The enclosing parseSelect call owns
		// the remaining set-operation chain and the one trailing compound tail.
		rightSelect, err := p.parseSelectTerm()
		if err != nil {
			return err
		}

		// Create the union clause
		unionClause := &UnionClause{
			Type:  unionType,
			Right: rightSelect,
		}

		// Find the end of the union chain and append
		if sel.Union == nil {
			sel.Union = unionClause
		} else {
			current := sel.Union
			for current.Next != nil {
				current = current.Next
			}
			current.Next = unionClause
		}
	}
	return nil
}

// Keep UNPIVOT usable as an ordinary alias outside the clause.
func (p *Parser) startsUnpivot() bool {
	return p.contextualWord(p.cur, "UNPIVOT") && (p.peek.Val == "(" || p.contextualWord(p.peek, "INCLUDE") || p.contextualWord(p.peek, "EXCLUDE"))
}

func (p *Parser) parseUnpivot(s *Select) error {
	p.next()
	u := &UnpivotClause{}
	if p.contextualWord(p.cur, "INCLUDE") || p.contextualWord(p.cur, "EXCLUDE") {
		u.IncludeNulls = p.contextualWord(p.cur, "INCLUDE")
		p.next()
		if err := p.expectKeyword("NULLS"); err != nil {
			return err
		}
	}
	if err := p.expectSymbol("("); err != nil {
		return err
	}
	u.Value = strings.ToLower(p.parseIdentLike())
	if err := p.expectKeyword("FOR"); err != nil {
		return err
	}
	u.Name = strings.ToLower(p.parseIdentLike())
	if u.Name == "" || u.Value == "" || u.Name == u.Value {
		return p.errf("UNPIVOT requires distinct name and value columns")
	}
	if err := p.expectKeyword("IN"); err != nil {
		return err
	}
	if err := p.expectSymbol("("); err != nil {
		return err
	}
	for {
		name := p.parseIdentLike()
		if name == "" {
			return p.errf("expected column in UNPIVOT list")
		}
		col := UnpivotColumn{Column: strings.ToLower(name), Label: name}
		if p.cur.Typ == tKeyword && p.cur.Val == "AS" {
			p.next()
			if p.cur.Typ == tString {
				col.Label = p.cur.Val
				p.next()
			} else {
				col.Label = p.parseIdentLike()
				if col.Label == "" {
					return p.errf("expected UNPIVOT label")
				}
			}
		}
		u.Columns = append(u.Columns, col)
		if p.cur.Typ != tSymbol || p.cur.Val != "," {
			break
		}
		p.next()
	}
	if err := p.expectSymbol(")"); err != nil {
		return err
	}
	if err := p.expectSymbol(")"); err != nil {
		return err
	}
	alias, err := p.parseOptionalAlias(aliasOr(s.From), "expected UNPIVOT alias")
	if err != nil {
		return err
	}
	u.Alias = strings.ToLower(alias)
	s.Unpivot = u
	return nil
}
