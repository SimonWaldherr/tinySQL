package storage

import (
	"fmt"
	"strings"
)

// UniqueIndexViolation distinguishes duplicate keys from evaluation failures.
// INSERT OR IGNORE must never suppress an invalid index or predicate.
type UniqueIndexViolation string

func (e UniqueIndexViolation) Error() string { return string(e) }

// IndexPredicate contains only derived, immutable state. The original SQL
// travels with the index through snapshots, copies and WAL recovery.
type IndexPredicate struct {
	Test    func([]any) (bool, error)
	Columns map[string]bool
}

// CompileIndexPredicate is installed once by the SQL engine at initialization.
// Storage-only clients cannot safely change an expression-filtered index.
var CompileIndexPredicate func(*Table, string) (*IndexPredicate, error)

func (idx *SecondaryIndex) CompiledPredicate(t *Table) (*IndexPredicate, error) {
	if compiled := idx.compiled.Load(); compiled != nil {
		return compiled, nil
	}
	if CompileIndexPredicate == nil || idx.Predicate == "" {
		return nil, fmt.Errorf("index %q: missing predicate or compiler", idx.Name)
	}
	p, err := CompileIndexPredicate(t, idx.Predicate)
	if err != nil {
		return nil, fmt.Errorf("index %q: %w", idx.Name, err)
	}
	idx.compiled.Store(p)
	return p, nil
}

func (idx *SecondaryIndex) MatchesPredicate(t *Table, row []any) (bool, error) {
	p, err := idx.CompiledPredicate(t)
	if err != nil {
		return false, err
	}
	return p.Test(row)
}

// PredicateUses also conservatively requests maintenance on a compile
// failure so the actual write can report the error.
func (idx *SecondaryIndex) PredicateUses(t *Table, name string) bool {
	if idx.Filter != IndexExpression {
		return false
	}
	p, err := idx.CompiledPredicate(t)
	return err != nil || p.Columns[strings.ToLower(name)]
}
