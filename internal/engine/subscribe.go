package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"reflect"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

var errQuerySubscriptionClosed = errors.New("query subscription closed")

// QueryChange is a multiset delta: remove one occurrence for every Removed row,
// then add each Added row. Initial replaces the entire result. There is no row
// ordering contract. Slow readers may observe several commits as one delta.
type QueryChange struct {
	Initial bool
	Cols    []string
	Added   []Row
	Removed []Row
	// ScannedRows counts candidates evaluated for this change, useful for
	// observing incremental versus fallback execution. It is -1 when the
	// general SELECT executor does not expose a candidate count.
	ScannedRows int
}

// QuerySubscription owns one worker and a one-element output queue. Close or
// cancel the context when done. Errors terminate Changes and are available in Err.
type QuerySubscription struct {
	Changes   <-chan QueryChange
	cancel    context.CancelCauseFunc
	done      chan struct{}
	mu        sync.Mutex
	err       error
	state     *querySubscriptionState
	delivered atomic.Uint64
	sendNanos atomic.Int64
}

// Close stops the worker and unregisters the change watcher.
func (s *QuerySubscription) Close() {
	s.cancel(errQuerySubscriptionClosed)
	<-s.done
}

// Err reports a refresh failure or the parent context's cancellation cause.
// Explicit Close and database shutdown end the subscription with no error.
func (s *QuerySubscription) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// SubscribeSQL delivers result deltas for SELECTs, including views, joins,
// aggregates, CTEs and set operations. Simple physical-table queries update
// incrementally; other queries are re-executed on database change notifications.
// ORDER BY affects LIMIT/OFFSET membership, but deltas have no ordering contract.
func SubscribeSQL(ctx context.Context, db *storage.DB, tenant, query string) (*QuerySubscription, error) {
	return SubscribeSQLWithOptions(ctx, db, tenant, query, SubscriptionOptions{})
}

// SubscriptionOptions bounds retained/published results, not executor working
// memory. Zero leaves a limit disabled. Bytes count JSON-encoded row payloads.
type SubscriptionOptions struct {
	MaxResultRows  int
	MaxResultBytes int64
}

func SubscribeSQLWithOptions(ctx context.Context, db *storage.DB, tenant, query string, opts SubscriptionOptions) (*QuerySubscription, error) {
	if opts.MaxResultRows < 0 || opts.MaxResultBytes < 0 {
		return nil, fmt.Errorf("subscription limits must not be negative")
	}

	if db == nil {
		return nil, fmt.Errorf("database is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	stmt, err := NewParser(query).ParseStatement()
	if err != nil {
		return nil, err
	}
	sel, ok := stmt.(*Select)
	if !ok {
		return nil, fmt.Errorf("subscription requires a SELECT")
	}
	watch, err := db.WatchTableChanges(nil)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	state := &querySubscriptionState{db: db, tenant: tenant, query: sel, rows: make(map[int]Row), watch: watch, options: opts}
	initial, err := state.refresh(ctx)
	if err = subscriptionContextError(ctx, err); err != nil {
		watch.Close()
		cancel(err)
		return nil, err
	}
	output := make(chan QueryChange, 1)
	output <- *initial
	sub := &QuerySubscription{Changes: output, cancel: cancel, done: make(chan struct{}), state: state}
	go sub.run(ctx, output)
	return sub, nil
}

func subscriptionContextError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && (err == nil || errors.Is(err, ctxErr)) {
		return context.Cause(ctx)
	}
	return err
}

func (s *QuerySubscription) run(ctx context.Context, output chan<- QueryChange) {
	defer close(s.done)
	defer close(output)
	defer s.state.watch.Close()
	defer s.cancel(errQuerySubscriptionClosed)
	defer s.state.discardSnapshot()

	err := subscriptionContextError(ctx, s.publishChanges(ctx, output))
	if err != nil && !errors.Is(err, errQuerySubscriptionClosed) {
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
	}
}

func (s *QuerySubscription) publishChanges(ctx context.Context, output chan<- QueryChange) error {
	wake := s.state.watch.C
	dirty := false
	for {
		if !dirty {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case _, open := <-wake:
				if !open {
					return nil
				}
			}
		}
		dirty = false
		change, err := s.state.refresh(ctx)
		if err != nil {
			return err
		}
		if change == nil {
			continue
		}
		sendStart := time.Now()
	send:
		for {
			select {
			case output <- *change:
				s.delivered.Add(1)
				s.sendNanos.Add(time.Since(sendStart).Nanoseconds())
				break send
			case <-ctx.Done():
				return ctx.Err()
			case _, open := <-wake:
				if !open {
					return nil
				}
				dirty = true
			}
		}
	}
}

func subscriptionIncrementalEligible(sel *Select) bool {
	if !simpleSelectEligible(sel) || sel.Distinct || len(sel.OrderBy) > 0 || sel.Limit != nil || sel.Offset != nil || !subscriptionPredicate(sel.Where) {
		return false
	}
	for _, p := range sel.Projs {
		if _, ok := p.Expr.(*VarRef); !p.Star && !ok {
			return false
		}
	}
	return true
}

func subscriptionPredicate(e Expr) bool {
	switch ex := e.(type) {
	case nil, *Literal, *VarRef:
		return true
	case *Binary:
		return subscriptionPredicate(ex.Left) && subscriptionPredicate(ex.Right)
	case *Unary:
		return subscriptionPredicate(ex.Expr)
	case *IsNull:
		return subscriptionPredicate(ex.Expr)
	default:
		return false
	}
}

type querySubscriptionState struct {
	db                         *storage.DB
	tenant                     string
	query                      *Select
	table                      *storage.Table
	version, structural, count int
	cols                       []string
	rows                       map[int]Row
	full                       bool
	fullInitialized            bool
	snapshot                   []Row
	aggregate                  *subscriptionAggregate
	aggregateChecked           bool
	watch                      *storage.ChangeWatch
	options                    SubscriptionOptions
	scopeInitialized           bool
	scopeGeneration            uint64
	refreshes                  atomic.Uint64
	fullRefreshes              atomic.Uint64
	refreshNanos               atomic.Int64
}

func (s *querySubscriptionState) refresh(ctx context.Context) (result *QueryChange, err error) {
	start := time.Now()
	s.refreshes.Add(1)
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("internal error refreshing subscription: %v", recovered)
		}
		if err != nil {
			result = nil
			s.discardSnapshot()
		}
		s.refreshNanos.Add(time.Since(start).Nanoseconds())
	}()
	result, err = s.evaluate(ctx)
	if err == nil {
		err = s.checkBudget()
	}
	return result, err
}

func (s *querySubscriptionState) discardSnapshot() {
	s.table = nil
	s.rows = nil
	s.snapshot = nil
	s.aggregate = nil
}

func (s *querySubscriptionState) evaluate(ctx context.Context) (*QueryChange, error) {
	if err := checkCtx(ctx); err != nil {
		return nil, err
	}
	s.db.LockContentForRead()
	defer s.db.UnlockContentForRead()
	if err := checkCtx(ctx); err != nil {
		return nil, err
	}
	if err := checkPermission(ctx, s.db, s.query); err != nil {
		return nil, err
	}
	if s.watch != nil {
		generation := s.watch.Stats().Broadcasts
		if !s.scopeInitialized || generation != s.scopeGeneration {
			s.watch.SetTables(subscriptionTableDependencies(s.db, s.tenant, s.query))
			s.scopeInitialized = true
			s.scopeGeneration = generation
		}
	}
	if s.aggregate != nil {
		return s.refreshAggregate(ctx)
	}
	if s.full || !subscriptionIncrementalEligible(s.query) {
		s.full = true
		change, err := s.refreshFull(ctx)
		if err == nil && !s.aggregateChecked {
			err = s.tryInitializeAggregate(ctx)
		}
		return change, err
	}
	table, err := s.db.Get(s.tenant, s.query.From.Table)
	if err != nil {
		if s.table == nil {
			// Views and other non-physical sources are resolved by the executor.
			s.full = true
			return s.refreshFull(ctx)
		}
		return nil, err
	}
	initial := s.table == nil
	if !initial && table == s.table && table.Version == s.version {
		return nil, nil
	}
	template, ok, err := loadSimpleSelectPlanTemplate(table, s.query, false)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("SELECT is not supported by subscriptions")
	}
	if !initial && !slices.Equal(s.cols, template.outputCols) {
		return nil, fmt.Errorf("subscription result schema changed")
	}
	change := &QueryChange{Initial: initial, Cols: append([]string(nil), template.outputCols...)}
	updated, incremental := table.UpdatedRowsSince(s.structural)
	incremental = !initial && table == s.table && len(table.Rows) >= s.count && incremental
	var candidates []int
	if incremental {
		for _, i := range updated {
			if i < s.count {
				candidates = append(candidates, i)
			}
		}
		for i := s.count; i < len(table.Rows); i++ {
			candidates = append(candidates, i)
		}
		sort.Ints(candidates)
	}
	next := s.rows
	if !incremental {
		next = make(map[int]Row)
	}
	candidateCount := len(candidates)
	if !incremental {
		candidateCount = len(table.Rows)
	}
	// A projected row is borrowed until it changes. Only the snapshot and
	// the consumer's independently owned delta need fresh maps.
	var projected Row
	for candidate := 0; candidate < candidateCount; candidate++ {
		i := candidate
		if incremental {
			i = candidates[candidate]
		}
		if change.ScannedRows&63 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		change.ScannedRows++
		var match bool
		var err error
		if template.filter != nil {
			match, err = template.filter(table.Rows[i])
		} else {
			match, err = evalRawWhere(template, table.Rows[i])
		}
		if err != nil {
			return nil, err
		}
		var current Row
		if match {
			if projected == nil {
				projected = make(Row, template.rowMapCap)
			}
			if err := projectRawRowInto(template, table.Rows[i], projected); err != nil {
				return nil, err
			}
			current = projected
		}
		previous := s.rows[i]
		// Nil means the row did not pass the filter. Compare map entries
		// directly and use reflection only for the cell values.
		if (previous == nil) == (current == nil) && maps.EqualFunc(previous, current, reflect.DeepEqual) {
			// Keep the owned snapshot when the projection has not changed.
			current = previous
		} else {
			if previous != nil {
				out, err := cloneSubscriptionRow(previous)
				if err != nil {
					return nil, err
				}
				change.Removed = append(change.Removed, out)
			}
			if current != nil {
				// The projected values still belong to storage. Take a snapshot
				// only for changed rows, then isolate the reader's copy as well.
				current, err = cloneSubscriptionRow(current)
				if err != nil {
					return nil, err
				}
				out, err := cloneSubscriptionRow(current)
				if err != nil {
					return nil, err
				}
				change.Added = append(change.Added, out)
			}
		}
		if current != nil {
			next[i] = current
		} else {
			delete(next, i)
		}
	}
	if !incremental {
		// Rows beyond the new physical end can disappear after DELETE.
		for i := len(table.Rows); i < s.count; i++ {
			if old := s.rows[i]; old != nil {
				out, err := cloneSubscriptionRow(old)
				if err != nil {
					return nil, err
				}
				change.Removed = append(change.Removed, out)
			}
		}
	}
	s.rows = next
	s.table = table
	s.version = table.Version
	s.structural = table.StructVersion()
	s.count = len(table.Rows)
	s.cols = append(s.cols[:0], template.outputCols...)
	if !initial && len(change.Added) == 0 && len(change.Removed) == 0 {
		return nil, nil
	}
	return change, nil
}

func cloneSubscriptionRow(row Row) (Row, error) {
	out := make(Row, len(row))
	for key, v := range row {
		value, err := cloneSubscriptionValue(v)
		if err != nil {
			return nil, err
		}
		out[key] = value
	}
	return out, nil
}
func cloneSubscriptionValue(v any) (any, error) {
	switch x := v.(type) {
	case []byte:
		if x == nil {
			return []byte(nil), nil
		}
		return append([]byte{}, x...), nil
	case []float64:
		if x == nil {
			return []float64(nil), nil
		}
		return append([]float64{}, x...), nil
	case []any:
		if x == nil {
			return []any(nil), nil
		}
		out := make([]any, len(x))
		for i, v := range x {
			copy, err := cloneSubscriptionValue(v)
			if err != nil {
				return nil, err
			}
			out[i] = copy
		}
		return out, nil
	case map[string]any:
		if x == nil {
			return map[string]any(nil), nil
		}
		out := make(map[string]any, len(x))
		for k, v := range x {
			copy, err := cloneSubscriptionValue(v)
			if err != nil {
				return nil, err
			}
			out[k] = copy
		}
		return out, nil
	case time.Time:
		return x, nil
	case big.Int:
		return *new(big.Int).Set(&x), nil
	case big.Rat:
		return *new(big.Rat).Set(&x), nil
	case *big.Int:
		if x == nil {
			return (*big.Int)(nil), nil
		}
		return new(big.Int).Set(x), nil
	case *big.Rat:
		if x == nil {
			return (*big.Rat)(nil), nil
		}
		return new(big.Rat).Set(x), nil
	}
	if v != nil {
		switch reflect.TypeOf(v).Kind() {
		case reflect.Array:
			kind := reflect.TypeOf(v).Elem().Kind()
			if kind != reflect.String && (kind < reflect.Bool || kind > reflect.Complex128) {
				return nil, fmt.Errorf("unsupported mutable subscription value %T", v)
			}
		case reflect.Map, reflect.Slice, reflect.Pointer, reflect.Func, reflect.Chan, reflect.Struct:
			return nil, fmt.Errorf("unsupported mutable subscription value %T", v)
		}
	}
	return v, nil
}
