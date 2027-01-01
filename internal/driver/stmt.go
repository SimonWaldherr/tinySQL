// Prepared statements. A prepared query pre-parses its SQL once and rebinds
// only the parameter literals per execution, which is why the AST is reused
// under a pool rather than rebuilt.
package driver

import (
	"context"
	"database/sql/driver"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
	"github.com/SimonWaldherr/tinySQL/internal/sqlbind"
)

type stmt struct {
	c        *conn
	sql      string
	prepared *preparedQuery
	named    *namedParameters
}

// preparedBlob is an argument copy owned by a single positional bind slot.
type preparedBlob []byte

// preparedInsertBlob owns the checker copy. A raw driver caller reusing the
// checked value gets a new copy for each claim after the first.
type preparedInsertBlob struct {
	value   any // []byte boxed once for the checker and first bind
	owner   *preparedQuery
	claimed atomic.Bool
}

func (s *stmt) CheckNamedValue(nv *driver.NamedValue) error {
	// Bound literals already use int. Keep the caller's interface box
	// instead of converting int to int64 here and back at bind time.
	if _, ok := nv.Value.(int); ok && s.prepared != nil {
		return nil
	}
	if blob, ok := nv.Value.([]byte); ok && nv.Name == "" && s.prepared != nil && s.prepared.argOrder == nil {
		// Detach now so later parameter conversions cannot change this value.
		// A positional BLOB is bound once, so the AST can take this copy.
		detached := append([]byte(nil), blob...)
		slots := s.prepared.directInsertBlobs
		if nv.Ordinal > 0 && nv.Ordinal <= len(slots) && slots[nv.Ordinal-1] &&
			s.c != nil && s.c.srv != nil && !s.c.srv.embeddedDB {
			nv.Value = &preparedInsertBlob{value: detached, owner: s.prepared}
		} else {
			nv.Value = preparedBlob(detached)
		}
		return nil
	}
	return s.c.CheckNamedValue(nv)
}

// preparedQuery is an immutable prepared-statement template. Each execution
// borrows an exclusive AST plus literal slots from pool, which avoids both
// reparsing on warm workers and the former statement-wide mutex. A streamed
// SELECT keeps its borrowed AST until the returned driver.Rows reaches EOF or
// Close, because engine.ExecuteStream can still dereference bound literals
// after QueryContext has returned.
type preparedQuery struct {
	markerSQL         string
	markers           []string
	argOrder          []int // occurrence -> zero-based argument; nil for positional templates
	inputCount        int
	directInsertBlobs []bool // positional slots that appear directly in a compatible VALUES row
	pool              sync.Pool
}

// preparedExecution is intentionally owned by exactly one goroutine between
// acquire and release. Keeping the bindable literals together with their AST
// makes concurrent prepared statements race-free without cloning the AST for
// every query. release clears bound values so a pooled execution cannot retain
// caller BLOBs or other large parameter values.
type preparedExecution struct {
	owner        *preparedQuery
	statement    engine.Statement
	streamSelect engine.StreamableSelect
	params       []*engine.Literal
}

func (s *stmt) Close() error { return nil }

// Positional templates know their argument count independently of repeated
// occurrences. Named statements validate names and counts together.
func (s *stmt) NumInput() int {
	if s.prepared != nil && s.named == nil {
		return s.prepared.inputCount
	}
	return -1
}

func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	n := make([]driver.NamedValue, len(args))
	for i, v := range args {
		n[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.ExecContext(context.Background(), n)
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	n := make([]driver.NamedValue, len(args))
	for i, v := range args {
		n[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.QueryContext(context.Background(), n)
}

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	args, err := s.named.order(args)
	if err != nil {
		return nil, err
	}
	if s.prepared != nil {
		return s.execPrepared(ctx, args)
	}
	sqlStr, err := bindPlaceholders(s.sql, args)
	if err != nil {
		return nil, err
	}
	return s.c.execSQL(ctx, sqlStr)
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	args, err := s.named.order(args)
	if err != nil {
		return nil, err
	}
	if s.prepared != nil {
		return s.queryPrepared(ctx, args)
	}
	sqlStr, err := bindPlaceholders(s.sql, args)
	if err != nil {
		return nil, err
	}
	return s.c.querySQL(ctx, sqlStr)
}

func (s *stmt) queryPrepared(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if len(args) != s.prepared.inputCount {
		return nil, fmt.Errorf("tinysql: expected %d placeholder arguments, got %d", s.prepared.inputCount, len(args))
	}
	exec, err := s.prepared.acquire()
	if err != nil {
		return nil, err
	}
	s.prepared.bind(exec, args)

	// SELECTs can be consumed incrementally. Ownership of exec transfers to
	// the rows object, which releases it only after its stream has stopped.
	if !isWriteStatement(exec.statement) {
		return s.c.queryStatementWithExecution(ctx, exec.statement, exec)
	}

	// Keep DML (including RETURNING) on its established writer/durability path.
	// The resulting rows are deliberately materialized: a write must complete
	// atomically and be persisted before database/sql observes any RETURNING
	// row.
	defer exec.release()
	if statementReturnsRows(exec.statement) {
		rs, err := s.c.executeWriteStatement(ctx, exec.statement)
		if err != nil {
			return nil, err
		}
		return newResultRows(rs), nil
	}
	if _, err := s.c.execStatement(ctx, exec.statement); err != nil {
		return nil, err
	}
	return emptyRows{}, nil
}

// execPrepared runs a prepared INSERT/UPDATE/DELETE straight off its pooled
// AST, mirroring queryPrepared's SELECT path. This is what lets a repeated
// prepared DML statement skip both the bindPlaceholders text render (which,
// for a []byte argument, otherwise hex-encodes it into a SQL literal only to
// have the parser immediately decode that hex back into bytes) and the full
// lex/parse pass that a text-based Exec always pays.
func (s *stmt) execPrepared(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if len(args) != s.prepared.inputCount {
		return nil, fmt.Errorf("tinysql: expected %d placeholder arguments, got %d", s.prepared.inputCount, len(args))
	}
	exec, err := s.prepared.acquire()
	if err != nil {
		return nil, err
	}
	defer exec.release()
	s.prepared.bind(exec, args)
	return s.c.execStatement(ctx, exec.statement)
}

func driverValueLiteral(v any) any {
	// bindPlaceholders previously converted integer arguments into a decimal
	// SQL literal, which the parser represented as int where possible. Keep
	// that type behaviour so prepared index seeks use the same canonical keys.
	switch value := v.(type) {
	case int64:
		if int64(int(value)) == value {
			return int(value)
		}
		return value
	case preparedBlob:
		return []byte(value)
	case []byte:
		return append([]byte(nil), value...)
	default:
		return value
	}
}

const preparedMarkerPrefix = "__tinysql_prepared_param_"

// buildPreparedQuery compiles positional or numbered parameters into exclusive
// literal slots. Repeated numbered arguments have distinct AST occurrences.
func buildPreparedQuery(sqlText string) (*preparedQuery, error) {
	// User text must not collide with the private literal-slot markers.
	if strings.Contains(sqlText, preparedMarkerPrefix) {
		return nil, nil
	}
	markerSQL, count, ok := markerSQLForPositionalParams(sqlText)
	var argOrder []int
	inputCount := count
	if !ok {
		markerSQL, argOrder, inputCount, ok = markerSQLForNumberedParams(sqlText)
		count = len(argOrder)
	}
	if !ok || count == 0 {
		return nil, nil
	}
	markers := make([]string, count)
	for i := range markers {
		markers[i] = preparedMarkerPrefix + strconv.Itoa(i) + "__"
	}
	prepared := &preparedQuery{markerSQL: markerSQL, markers: markers, argOrder: argOrder, inputCount: inputCount}
	// Parse and validate once at Prepare time. Seeding the pool gives the
	// common single-goroutine path the original no-reparse behavior; additional
	// workers create isolated executions only when needed.
	exec, err := prepared.newExecution()
	if err != nil {
		return nil, err
	}
	if argOrder == nil {
		prepared.directInsertBlobs = directInsertBlobSlots(exec.statement, exec.params)
	}
	prepared.pool.Put(exec)
	return prepared, nil
}

func directInsertBlobSlots(statement engine.Statement, params []*engine.Literal) []bool {
	insert, ok := statement.(*engine.Insert)
	if !ok || len(insert.Rows) != 1 {
		return nil
	}
	if insert.OnConflict == nil && (insert.Cached || insert.OnConflictDoNothing || len(insert.Returning) > 0) ||
		insert.OnConflict != nil && insert.OnConflict.DoNothing {
		return nil
	}
	direct := make(map[*engine.Literal]struct{}, len(insert.Rows[0]))
	for _, expr := range insert.Rows[0] {
		if literal, ok := expr.(*engine.Literal); ok && literal.Parameter {
			direct[literal] = struct{}{}
		}
	}
	if len(direct) == 0 {
		return nil
	}
	slots := make([]bool, len(params))
	for i, literal := range params {
		_, slots[i] = direct[literal]
	}
	return slots
}

func (p *preparedQuery) bind(exec *preparedExecution, args []driver.NamedValue) {
	if p.argOrder == nil {
		for i, arg := range args {
			p.bindLiteral(exec.params[i], arg.Value)
		}
		return
	}
	for i, ordinal := range p.argOrder {
		p.bindLiteral(exec.params[i], args[ordinal].Value)
	}
}

func (p *preparedQuery) bindLiteral(literal *engine.Literal, value any) {
	if blob, ok := value.(*preparedInsertBlob); ok {
		owned := blob.value
		transfer := blob.owner == p
		if !transfer || blob.claimed.Swap(true) {
			owned = append([]byte(nil), owned.([]byte)...)
		}
		literal.BindValue(owned, transfer)
		return
	}
	literal.BindValue(driverValueLiteral(value), false)
}

func (p *preparedQuery) acquire() (*preparedExecution, error) {
	if value := p.pool.Get(); value != nil {
		return value.(*preparedExecution), nil
	}
	return p.newExecution()
}

func (exec *preparedExecution) release() {
	if exec == nil {
		return
	}
	p := exec.owner
	for _, literal := range exec.params {
		literal.BindValue(nil, false)
	}
	p.pool.Put(exec)
}

func (p *preparedQuery) newExecution() (*preparedExecution, error) {
	statement, err := engine.NewParser(p.markerSQL).ParseStatement()
	if err != nil {
		return nil, err
	}
	// SELECT borrows an AST until its rows stream is closed; DML remains fully
	// materialized before release. INSERT/UPDATE/DELETE are read-only over
	// their own AST during execution
	// (executeInsert/executeUpdate/executeDelete only ever read s.Rows/
	// s.Sets/s.Where to evaluate values and rebind via evalExpr; nothing
	// mutates the statement node itself), so the same acquire/rebind-
	// literals/release cycle that already makes concurrent SELECT reuse
	// race-free is equally safe for them. Any other statement kind (DDL,
	// transaction control, etc.) keeps the text-parse fallback.
	switch statement.(type) {
	case *engine.Select, *engine.Insert, *engine.Update, *engine.Delete:
	default:
		return nil, fmt.Errorf("tinysql: prepared fast path supports SELECT/INSERT/UPDATE/DELETE only")
	}
	markerPositions := make(map[string]int, len(p.markers))
	for i, marker := range p.markers {
		markerPositions[marker] = i
	}
	params := make([]*engine.Literal, len(p.markers))
	collectPreparedLiterals(reflect.ValueOf(statement), markerPositions, params)
	for i, literal := range params {
		if literal == nil {
			return nil, fmt.Errorf("tinysql: positional parameter %d was not parsed as a literal", i+1)
		}
		literal.Parameter = true
	}
	return &preparedExecution{owner: p, statement: statement, streamSelect: engine.SelectForStreaming(statement), params: params}, nil
}

func markerSQLForPositionalParams(sqlText string) (string, int, bool) {
	var out strings.Builder
	out.Grow(len(sqlText) + 32)
	count := 0
	for i := 0; i < len(sqlText); i++ {
		// Strings, quoted identifiers and comments never contain parameters.
		if end := sqlbind.SkipOpaque(sqlText, i); end > i {
			out.WriteString(sqlText[i:end])
			i = end - 1
			continue
		}
		ch := sqlText[i]
		if ch == '?' {
			out.WriteByte('\'')
			out.WriteString(preparedMarkerPrefix)
			out.WriteString(strconv.Itoa(count))
			out.WriteString("__'")
			count++
			continue
		}
		// Keep $1/:1 on the established text-binding path. This also avoids
		// interpreting PostgreSQL casts or identifiers containing a colon.
		if ch == '$' || ch == ':' {
			if i+1 < len(sqlText) && sqlText[i+1] >= '0' && sqlText[i+1] <= '9' {
				return "", 0, false
			}
		}
		out.WriteByte(ch)
	}
	return out.String(), count, true
}

var literalPtrType = reflect.TypeOf((*engine.Literal)(nil))

func collectPreparedLiterals(v reflect.Value, markers map[string]int, params []*engine.Literal) {
	if !v.IsValid() {
		return
	}
	if v.Type() == literalPtrType {
		if v.IsNil() {
			return
		}
		literal := v.Interface().(*engine.Literal)
		if marker, ok := literal.Val.(string); ok {
			if i, ok := markers[marker]; ok {
				params[i] = literal
			}
		}
		return
	}
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if !v.IsNil() {
			collectPreparedLiterals(v.Elem(), markers, params)
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Field(i).CanInterface() {
				collectPreparedLiterals(v.Field(i), markers, params)
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			collectPreparedLiterals(v.Index(i), markers, params)
		}
	case reflect.Map:
		// engine.Update.Sets is a map[string]Expr, so a placeholder in a SET
		// clause ("SET col = ?") only surfaces through this case. Map values
		// read via MapIndex are not addressable, but that is fine here: the
		// literal we need is the *engine.Literal pointer itself (the value
		// stored in the interface), not a field to write through the map --
		// literal.Val is mutated by acquire()/release() through that pointer,
		// which is the same object the map's Sets entry holds either way.
		for _, k := range v.MapKeys() {
			collectPreparedLiterals(v.MapIndex(k), markers, params)
		}
	}
}
