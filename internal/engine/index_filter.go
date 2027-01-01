package engine

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func init() {
	storage.CompileIndexPredicate = compileIndexPredicate
}

func (p *Parser) parseIndexFilter(cols []string) (storage.IndexFilter, string, error) {
	if p.cur.Typ != tKeyword || p.cur.Val != "WHERE" {
		return storage.IndexAll, "", nil
	}
	p.next()
	start := p.cur.Pos
	expr, err := p.parseExpr()
	if err != nil {
		return 0, "", err
	}
	if invalidIndexExpr(expr) {
		return 0, "", p.errf("partial index requires a deterministic row expression")
	}
	// Retain the compact representation for existing indexes. A lookup
	// can prove these two predicates from the leading key alone.
	leading := func(e Expr) bool {
		v, ok := e.(*VarRef)
		return ok && len(cols) > 0 && strings.EqualFold(v.Name, cols[0])
	}
	switch e := expr.(type) {
	case *IsNull:
		if e.Negate && leading(e.Expr) {
			return storage.IndexNotNull, "", nil
		}
	case *Binary:
		if lit, ok := e.Right.(*Literal); ok && lit.Val == "" && (e.Op == "!=" || e.Op == "<>") && leading(e.Left) {
			return storage.IndexNonEmpty, "", nil
		}
	}
	return storage.IndexExpression, strings.TrimSpace(p.lx.s[start:p.cur.Pos]), nil
}

// Fail closed for new AST nodes and for functions whose result could change
// between an insert and a later delete or recovery.
func invalidIndexExpr(expr Expr) bool {
	switch e := expr.(type) {
	case nil, *VarRef:
		return false
	case *Literal:
		return e.Parameter
	case *Unary, *Binary, *IsNull, *BetweenExpr, *CaseExpr, *LikeExpr:
	case *InExpr:
		if e.Subquery {
			return true
		}
	case *FuncCall:
		if e.Over != nil || e.Filter != nil || e.Star || e.Distinct {
			return true
		}
		switch strings.ToUpper(e.Name) {
		case "LOWER", "UPPER", "LENGTH", "TRIM", "ABS":
			if len(e.Args) != 1 {
				return true
			}
		case "NULLIF", "IFNULL":
			if len(e.Args) != 2 {
				return true
			}
		case "COALESCE":
			if len(e.Args) < 2 {
				return true
			}
		default:
			return true
		}
		if boundFuncHandler(e) == nil {
			return true
		}
	default:
		return true
	}
	return anyExprChild(expr, invalidIndexExpr)
}

func compileIndexPredicate(t *storage.Table, sql string) (*storage.IndexPredicate, error) {
	expr, err := parseCheckExpr(sql)
	if err != nil {
		return nil, err
	}
	if invalidIndexExpr(expr) || !isSimpleRawExpr(expr) {
		return nil, fmt.Errorf("invalid partial index predicate")
	}
	columns := make(map[string]bool)
	var collect func(Expr) bool
	collect = func(e Expr) bool {
		if v, ok := e.(*VarRef); ok {
			name := strings.ToLower(v.Name)
			if prefix, col, qualified := strings.Cut(name, "."); qualified {
				if !strings.EqualFold(prefix, t.Name) {
					err = fmt.Errorf("unknown table %q in index predicate", prefix)
					return true
				}
				name = col
			}
			if _, err = t.ColIndex(name); err != nil {
				return true
			}
			columns[name] = true
		}
		return anyExprChild(e, collect)
	}
	if collect(expr) {
		return nil, err
	}
	// Use the planner's evaluator directly on stored values. Bulk creation
	// and maintenance need no per-row map with all column aliases.
	plan := simpleSelectPlan{colIndex: simpleColumnIndex(t, t.Name), ctx: context.Background()}
	test := func(row []any) (bool, error) {
		v, err := evalRawExpr(&plan, row, expr)
		return toTri(v) == tvTrue, err
	}
	return &storage.IndexPredicate{Test: test, Columns: columns}, nil
}

// A conservative proof is enough. An unproved predicate falls back to a
// full scan. In particular a parameter's current value is not a permanent
// guarantee for future executions of the same prepared statement.
func indexPredicateImplied(where Expr, predicate string) bool {
	filter, err := parseCheckExpr(predicate)
	if err != nil {
		return false
	}
	var contains func(Expr, Expr) bool
	contains = func(query, term Expr) bool {
		if b, ok := term.(*Binary); ok && b.Op == "AND" {
			return contains(query, b.Left) && contains(query, b.Right)
		}
		if b, ok := query.(*Binary); ok && b.Op == "AND" {
			return contains(b.Left, term) || contains(b.Right, term)
		}
		return reflect.DeepEqual(query, term)
	}
	return contains(where, filter)
}

func sameIndexPredicate(a, b string) bool {
	if a == b {
		return true
	}
	left, err := parseCheckExpr(a)
	if err != nil {
		return false
	}
	right, err := parseCheckExpr(b)
	return err == nil && reflect.DeepEqual(left, right)
}
