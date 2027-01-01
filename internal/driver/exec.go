// Executing statements on a connection, and the parsed-statement cache that
// avoids re-parsing repeated query text. Also the SQL-level transaction control
// (BEGIN/COMMIT/ROLLBACK issued as statements rather than through BeginTx).
package driver

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	query, args, err := bindNamedParameters(query, args)
	if err != nil {
		return nil, err
	}
	// database/sql routes db.Exec/tx.Exec straight here whenever the driver
	// implements driver.ExecerContext (conn does) -- an explicit db.Prepare
	// is never involved, so stmt.go's prepared/pooled AST reuse never
	// engages for this extremely common calling pattern (an application
	// re-issuing the same parameterized INSERT/UPDATE/DELETE text with new
	// bound values on every call, e.g. a batch-insert loop). execPreparedFor
	// gives that same shape the same benefit: skip bindPlaceholders' text
	// render (which hex-encodes every []byte argument into a SQL literal)
	// and the full lex/parse pass that would otherwise follow, per call.
	if len(args) != 0 {
		if pq, _ := execPreparedFor(query); pq != nil && len(args) == pq.inputCount {
			if exec, err := pq.acquire(); err == nil {
				defer exec.release()
				pq.bind(exec, args)
				return c.execStatement(ctx, exec.statement)
			}
		}
	}
	sqlStr, err := bindPlaceholders(query, args)
	if err != nil {
		return nil, err
	}
	if len(args) == 0 && strings.Contains(sqlStr, ";") {
		p := engine.NewParser(sqlStr)
		if word, _ := p.LeadingKeywords(); word == "CREATE" {
			if batch, err := p.ParseSchemaBatch(); err == nil && len(batch) > 1 {
				return c.execSchemaBatch(ctx, batch)
			}
		}
	}
	return c.execSQL(ctx, sqlStr)
}

// Publish all objects together in autocommit. In an explicit transaction
// transaction control remains entirely with the caller.
func (c *conn) execSchemaBatch(ctx context.Context, batch []engine.Statement) (driver.Result, error) {
	own := !c.inTx
	if own {
		if _, err := c.BeginTx(ctx, driver.TxOptions{}); err != nil {
			return nil, err
		}
		defer c.discardOpenTx()
	}
	for _, stmt := range batch {
		if _, err := c.execStatement(ctx, stmt); err != nil {
			return nil, err
		}
	}
	if own {
		if err := c.commitTx(ctx); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(0), nil
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	query, args, err := bindNamedParameters(query, args)
	if err != nil {
		return nil, err
	}
	// Mirrors ExecContext above for db.Query/tx.Query, but only takes the
	// cached-AST path for a plain SELECT: querySQL's text path additionally
	// knows how to run a DML statement with a RETURNING clause under the
	// write/persistence path instead of a bare reader lock (see
	// isWriteStatement/executeWriteStatement in query.go), and duplicating
	// that branching here is not worth the risk for what would be an unusual
	// way to call RETURNING. A cached INSERT/UPDATE/DELETE AST (built by an
	// ExecContext call reusing the same text) is simply not reused here;
	// queryPreparedAdHoc reports ok=false and this falls back to the
	// existing text path.
	if len(args) != 0 {
		if pq, _ := execPreparedFor(query); pq != nil && len(args) == pq.inputCount {
			if rows, ok, err := c.queryPreparedAdHoc(ctx, pq, args); ok {
				return rows, err
			}
		}
	}
	sqlStr, err := bindPlaceholders(query, args)
	if err != nil {
		return nil, err
	}
	return c.querySQL(ctx, sqlStr)
}

// queryPreparedAdHoc runs a cached prepared-AST SELECT for QueryContext's
// ad-hoc (no explicit db.Prepare) callers. ok is false -- with no error worth
// reporting -- when pq's cached AST is not a plain SELECT, or acquiring an
// execution failed; the caller falls back to the text-binding path.
func (c *conn) queryPreparedAdHoc(ctx context.Context, pq *preparedQuery, args []driver.NamedValue) (driver.Rows, bool, error) {
	exec, err := pq.acquire()
	if err != nil {
		return nil, false, nil
	}
	if _, ok := exec.statement.(*engine.Select); !ok {
		exec.release()
		return nil, false, nil
	}
	pq.bind(exec, args)
	// queryStatementWithExecution takes ownership of the borrowed execution and
	// returns it only once the result stream has stopped. Releasing here would
	// race a later QueryContext binding against the producer's WHERE/projection
	// evaluation.
	rows, err := c.queryStatementWithExecution(ctx, exec.statement, exec)
	return rows, true, err
}

// execPreparedCache is a bounded, process-wide cache of preparedQuery
// templates for ad-hoc DML/SELECT issued via ExecContext/QueryContext
// (i.e. without an explicit db.Prepare call). Keyed by the raw, unbound SQL
// text -- the point is to look this up *before* paying bindPlaceholders'
// text-render cost, unlike parsedStmtCache below which is keyed by the
// already-substituted text.
//
// A *preparedQuery's AST references tables/columns only by name (see
// engine.Insert/Update/Delete/Select) and resolves them fresh against
// whichever *storage.DB and tenant the caller's engine.Execute/queryStatement/
// execStatement call supplies -- it carries no assumption about which
// database it runs against, the same way parsedStmtCache's shared SELECT ASTs
// already don't. Sharing one process-wide, so the same INSERT text reused
// against a different connection (or a different tinySQL database entirely)
// still gets a cache hit; acquire()/release()'s existing pool protocol is
// what already makes concurrent reuse of one preparedQuery race-free for
// db.Prepare-based callers, and that protocol does not care who called it.
var (
	execPreparedMu    sync.RWMutex
	execPreparedCache = make(map[string]*preparedQuery)
)

const (
	execPreparedCacheMaxEntries = 256
	execPreparedCacheMaxSQLLen  = 8 << 10
)

// execPreparedFor returns a cached preparedQuery for sqlStr, building and
// caching one on a cold miss. It returns a nil *preparedQuery -- never an
// error worth surfacing -- when sqlStr is too long to cache, uses unsupported/mixed parameter forms, has no placeholders at
// all, or is not a SELECT/INSERT/UPDATE/DELETE: callers fall back to the
// text-binding path unchanged in every such case, which remains the sole
// source of truth for a genuine syntax error (buildPreparedQuery's own
// error, e.g. "prepared fast path supports ... only", is deliberately
// swallowed here rather than surfaced, so a shape this cache does not serve
// still gets the same error text it always did).
func execPreparedFor(sqlStr string) (*preparedQuery, error) {
	if len(sqlStr) > execPreparedCacheMaxSQLLen {
		return nil, nil
	}
	execPreparedMu.RLock()
	pq := execPreparedCache[sqlStr]
	execPreparedMu.RUnlock()
	if pq != nil {
		return pq, nil
	}
	built, err := buildPreparedQuery(sqlStr)
	if err != nil || built == nil {
		return nil, nil
	}
	execPreparedMu.Lock()
	if existing := execPreparedCache[sqlStr]; existing != nil {
		built = existing
	} else {
		if len(execPreparedCache) >= execPreparedCacheMaxEntries {
			// Random eviction via map iteration order, matching
			// parsedStmtCache: a bad eviction just costs one rebuild.
			for k := range execPreparedCache {
				if len(execPreparedCache) < execPreparedCacheMaxEntries {
					break
				}
				delete(execPreparedCache, k)
			}
		}
		execPreparedCache[sqlStr] = built
	}
	execPreparedMu.Unlock()
	return built, nil
}

// Non-context fallbacks
func (c *conn) Exec(query string, args []driver.Value) (driver.Result, error) {
	n := make([]driver.NamedValue, len(args))
	for i, v := range args {
		n[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return c.ExecContext(context.Background(), query, n)
}

func (c *conn) Query(query string, args []driver.Value) (driver.Rows, error) {
	n := make([]driver.NamedValue, len(args))
	for i, v := range args {
		n[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return c.QueryContext(context.Background(), query, n)
}

func (c *conn) currentDB() *storage.DB {
	if c.inTx && c.shadow != nil {
		return c.shadow
	}
	return c.srv.db
}

// parsedStmtCache is a bounded, process-wide cache of parsed statements
// keyed by the final (post-placeholder-binding) SQL text. Applications going
// through database/sql re-issue the same statement text on every call —
// dashboards, health checks, catalog queries, RAG query templates — and
// previously paid a full lex+parse each time. Only SELECT/EXPLAIN results
// are cached: they are the shapes that repeat, and read statements are
// naturally re-executed from a shared AST elsewhere (the public
// ParseSQL-once/Execute-many pattern), so cross-connection reuse is safe.
// Oversized statements (bulk INSERTs, inlined vector literals — unique per
// call) are parsed directly and never stored, so they cannot churn the
// cache.
var (
	parsedStmtMu       sync.RWMutex
	parsedStmtCache    = make(map[string]engine.Statement)
	parsedStmtInFlight = make(map[string]*parsedStmtCall)
)

// parsedStmtCall is a small, channel-based singleflight for cold parse-cache
// misses. It deliberately lives beside the cache instead of adding another
// dependency: the leader parses once, concurrent readers wait without holding
// a mutex, and every waiter receives the same immutable SELECT/EXPLAIN AST.
// DML is never shared this way because it can carry connection-local state.
type parsedStmtCall struct {
	done   chan struct{}
	stmt   engine.Statement
	err    error
	shared bool
}

const (
	parsedStmtCacheMaxEntries = 256
	parsedStmtCacheMaxSQLLen  = 8 << 10
)

func parseSQLCached(sqlStr string) (engine.Statement, error) {
	return parseSQLCachedContext(context.Background(), sqlStr)
}

// Cache waiters can abandon a cold parse without canceling the shared leader.
// Parsing itself is synchronous; the parser does not yet accept a context.
func parseSQLCachedContext(ctx context.Context, sqlStr string) (engine.Statement, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cacheable := len(sqlStr) <= parsedStmtCacheMaxSQLLen && parseCacheCandidate(sqlStr)
	if !cacheable {
		return engine.NewParser(sqlStr).ParseStatement()
	}

	parsedStmtMu.RLock()
	st, ok := parsedStmtCache[sqlStr]
	parsedStmtMu.RUnlock()
	if ok {
		return st, nil
	}

	// Register a leader while holding the short cache mutex. Waiters release
	// it before blocking, so a cold burst neither serializes readers nor causes
	// N identical lex/parse passes.
	parsedStmtMu.Lock()
	if st, ok := parsedStmtCache[sqlStr]; ok {
		parsedStmtMu.Unlock()
		return st, nil
	}
	if call := parsedStmtInFlight[sqlStr]; call != nil {
		parsedStmtMu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-call.done:
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if call.err != nil {
			return nil, call.err
		}
		if call.shared {
			return call.stmt, nil
		}
		// A malformed read-shaped statement is not shared. This branch is
		// defensive: cache candidates are SELECT/EXPLAIN only.
		return engine.NewParser(sqlStr).ParseStatement()
	}
	call := &parsedStmtCall{done: make(chan struct{})}
	parsedStmtInFlight[sqlStr] = call
	parsedStmtMu.Unlock()

	p := engine.NewParser(sqlStr)
	var err error
	st, err = p.ParseStatement()
	if err == nil {
		switch st.(type) {
		case *engine.Select, *engine.Explain:
			call.shared = true
		}
	}

	parsedStmtMu.Lock()
	if err == nil && call.shared {
		if len(parsedStmtCache) >= parsedStmtCacheMaxEntries {
			// Random eviction via map iteration order; a bad eviction just
			// costs one re-parse.
			for k := range parsedStmtCache {
				if len(parsedStmtCache) < parsedStmtCacheMaxEntries {
					break
				}
				delete(parsedStmtCache, k)
			}
		}
		parsedStmtCache[sqlStr] = st
	}
	call.stmt = st
	call.err = err
	delete(parsedStmtInFlight, sqlStr)
	close(call.done)
	parsedStmtMu.Unlock()
	return st, err
}

// parseCacheCandidate keeps DML out of the cold-miss coordinator. A write
// cannot be shared safely between connections, and coordinating it would only
// serialize a burst of independent mutations. The parser remains the final
// authority; this inexpensive check merely limits the immutable read cache.
func parseCacheCandidate(sqlStr string) bool {
	sqlStr = strings.TrimLeft(sqlStr, " \t\r\n")
	end := 0
	for end < len(sqlStr) {
		ch := sqlStr[end]
		if (ch < 'A' || ch > 'Z') && (ch < 'a' || ch > 'z') {
			break
		}
		end++
	}
	if end == 0 {
		return false
	}
	keyword := sqlStr[:end]
	return asciiKeywordEqual(keyword, "SELECT") || asciiKeywordEqual(keyword, "EXPLAIN")
}

//nolint:gocyclo // execSQL coordinates parsing, locking, WAL, and transaction paths.
func (c *conn) execSQL(ctx context.Context, sqlStr string) (driver.Result, error) {
	// Transaction-control statements are always short and keyword-only, so
	// bail out before normalizeTransactionSQL's ToUpper/Fields/Join pass
	// unless the text could plausibly be one: that pass used to run over the
	// full substituted SQL text of every statement, including a bulk INSERT
	// with kilobytes of inlined literals.
	if looksLikeTransactionControl(sqlStr) {
		if res, handled, err := c.execTransactionControl(ctx, sqlStr); handled {
			return res, err
		}
	}
	st, err := parseSQLCachedContext(ctx, sqlStr)
	if err != nil {
		return nil, err
	}
	return c.execStatement(ctx, st)
}

// looksLikeTransactionControl reports whether sqlStr's first keyword could
// start a transaction-control statement, without allocating or scanning past
// it. It is intentionally over-inclusive (BEGIN/START/COMMIT/END/ROLLBACK cover
// every case execTransactionControl actually recognizes) -- the full,
// authoritative check still happens there; this only skips that check's
// whole-string ToUpper/Fields/Join cost for the common case of a statement
// that plainly starts with SELECT/INSERT/UPDATE/DELETE/etc.
//
// END is routed even though it is a keyword inside CASE ... END and trigger
// bodies, because no statement in this dialect *starts* with END: the only
// first-word END is SQLite's COMMIT synonym. Routing it here costs a
// non-matching statement nothing but one classify pass.
func looksLikeTransactionControl(sqlStr string) bool {
	s := strings.TrimLeft(sqlStr, " \t\r\n")
	end := 0
	for end < len(s) && end < 16 {
		ch := s[end]
		if (ch < 'A' || ch > 'Z') && (ch < 'a' || ch > 'z') {
			break
		}
		end++
	}
	keyword := s[:end]
	return asciiKeywordEqual(keyword, "BEGIN") ||
		asciiKeywordEqual(keyword, "START") ||
		asciiKeywordEqual(keyword, "COMMIT") ||
		asciiKeywordEqual(keyword, "END") ||
		asciiKeywordEqual(keyword, "ROLLBACK") ||
		asciiKeywordEqual(keyword, "SAVEPOINT") ||
		asciiKeywordEqual(keyword, "RELEASE")
}

// asciiKeywordEqual compares a source keyword with its uppercase SQL spelling
// without allocating an uppercased temporary. Both callers have already
// limited input to ASCII letters, so byte-wise folding is equivalent to
// strings.ToUpper for the classification decision.
func asciiKeywordEqual(s, upper string) bool {
	if len(s) != len(upper) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upper[i] {
			return false
		}
	}
	return true
}

// txAction is the transaction verb a control statement resolves to, or txNone
// when the statement is not transaction control at all and must be handed to
// the engine.
type txAction int

const (
	txNone txAction = iota
	txBegin
	txCommit
	txRollback
	txSavepointCreate
	txSavepointRollback
	txSavepointRelease
)

// classifyTransactionSQL maps an already-normalized (upper-cased,
// whitespace-collapsed, semicolon-stripped) statement onto a transaction verb.
//
// It exists so the SQLite spellings a migrant actually types resolve instead of
// falling through to the engine, where they surfaced as a baffling
// `no such table "..."`. Two groups are deliberately folded together:
//
//   - END / END TRANSACTION are SQLite's synonyms for COMMIT.
//   - BEGIN DEFERRED / IMMEDIATE / EXCLUSIVE all mean plain BEGIN here. That is
//     not a white lie: tinySQL serializes writers behind a writer semaphore
//     acquired for the whole transaction, so every tinySQL transaction already
//     behaves like SQLite's IMMEDIATE (a write lock taken up front) rather than
//     like SQLite's deferred default (lock taken at first write, hence
//     SQLITE_BUSY mid-transaction). Honoring the strongest of the three and
//     accepting the weaker spellings as that is strictly closer to what the
//     engine does than rejecting them.
//
// SAVEPOINT, RELEASE [SAVEPOINT] and ROLLBACK [TRANSACTION|WORK] TO [SAVEPOINT]
// are matched with their name in classifyTransactionSQLWithTarget. A savepoint
// is only meaningful inside a transaction; conn.savepoint enforces that. Each
// verb is handled explicitly, never aliased onto COMMIT or ROLLBACK, because a
// ROLLBACK TO that silently discarded the whole transaction would lose work the
// caller expected to keep.
func classifyTransactionSQL(norm string) (txAction, bool) {
	action, readOnly, _ := classifyTransactionSQLWithTarget(norm)
	return action, readOnly
}

func classifyTransactionSQLWithTarget(norm string) (txAction, bool, string) {
	switch norm {
	case "COMMIT", "COMMIT TRANSACTION", "END", "END TRANSACTION":
		return txCommit, false, ""
	case "ROLLBACK", "ROLLBACK TRANSACTION":
		return txRollback, false, ""
	}
	if rest, ok := strings.CutPrefix(norm, "SAVEPOINT "); ok && !strings.Contains(rest, " ") && rest != "" {
		return txSavepointCreate, false, rest
	}
	if rest, ok := strings.CutPrefix(norm, "RELEASE SAVEPOINT "); ok && !strings.Contains(rest, " ") && rest != "" {
		return txSavepointRelease, false, rest
	}
	if rest, ok := strings.CutPrefix(norm, "RELEASE "); ok && !strings.Contains(rest, " ") && rest != "" {
		return txSavepointRelease, false, rest
	}
	for _, prefix := range []string{
		"ROLLBACK TRANSACTION TO SAVEPOINT ",
		"ROLLBACK WORK TO SAVEPOINT ",
		"ROLLBACK TO SAVEPOINT ",
		"ROLLBACK TRANSACTION TO ",
		"ROLLBACK WORK TO ",
		"ROLLBACK TO ",
	} {
		if rest, ok := strings.CutPrefix(norm, prefix); ok && !strings.Contains(rest, " ") && rest != "" {
			return txSavepointRollback, false, rest
		}
	}
	// READ ONLY is a suffix on any BEGIN/START form, so strip it once here
	// instead of doubling the case list below.
	readOnly := false
	if rest, cut := strings.CutSuffix(norm, " READ ONLY"); cut {
		readOnly = true
		norm = rest
	}
	switch norm {
	case "BEGIN", "BEGIN TRANSACTION",
		"BEGIN DEFERRED", "BEGIN DEFERRED TRANSACTION",
		"BEGIN IMMEDIATE", "BEGIN IMMEDIATE TRANSACTION",
		"BEGIN EXCLUSIVE", "BEGIN EXCLUSIVE TRANSACTION",
		"START TRANSACTION":
		return txBegin, readOnly, ""
	}
	return txNone, false, ""
}

func (c *conn) execTransactionControl(ctx context.Context, sqlStr string) (driver.Result, bool, error) {
	action, readOnly, target := classifyTransactionSQLWithTarget(normalizeTransactionSQL(sqlStr))
	switch action {
	case txBegin:
		if c.inTx {
			return nil, true, fmt.Errorf("tinysql: transaction already active")
		}
		if _, err := c.BeginTx(ctx, driver.TxOptions{ReadOnly: readOnly}); err != nil {
			return nil, true, err
		}
		return driver.RowsAffected(0), true, nil
	case txCommit:
		if err := c.commitTx(ctx); err != nil {
			return nil, true, err
		}
		return driver.RowsAffected(0), true, nil
	case txRollback:
		if err := c.rollbackTx(); err != nil {
			return nil, true, err
		}
		return driver.RowsAffected(0), true, nil
	case txSavepointCreate:
		if err := c.savepoint(target); err != nil {
			return nil, true, err
		}
		return driver.RowsAffected(0), true, nil
	case txSavepointRollback:
		if err := c.rollbackToSavepoint(target); err != nil {
			return nil, true, err
		}
		return driver.RowsAffected(0), true, nil
	case txSavepointRelease:
		if err := c.releaseSavepoint(target); err != nil {
			return nil, true, err
		}
		return driver.RowsAffected(0), true, nil
	default:
		return nil, false, nil
	}
}

func normalizeTransactionSQL(sqlStr string) string {
	s := strings.TrimSpace(sqlStr)
	for strings.HasSuffix(s, ";") {
		s = strings.TrimSpace(strings.TrimSuffix(s, ";"))
	}
	return strings.Join(strings.Fields(strings.ToUpper(s)), " ")
}

// affectedRows extracts the count from a command's single {countCell: n}
// result row. RETURNING instead projects one result row per affected row.
func affectedRows(rs *engine.ResultSet, countCell string) int64 {
	if rs == nil {
		return 0
	}
	if len(rs.Rows) == 1 && len(rs.Cols) == 1 && rs.Cols[0] == countCell {
		switch n := rs.Rows[0][countCell].(type) {
		case int:
			return int64(n)
		case int64:
			return n
		case float64:
			return int64(n)
		}
	}
	return int64(len(rs.Rows))
}

// isWriteStatement identifies statements that need the writer slot and the
// durability path. The engine also recognizes option-declared read-only stored
// procedures; unknown and legacy CALLs remain conservatively mutating so DDL,
// catalog actions, jobs, RBAC and procedure writes cannot bypass persistence.
func isWriteStatement(st engine.Statement) bool {
	return !engine.IsReadOnlyStatement(st)
}

// executeWriteStatement executes a write using the one canonical locking,
// transaction, WAL, and persistence path. QueryContext uses it for DML
// RETURNING so those rows do not accidentally run under a reader lock or skip
// the durability acknowledgement that ExecContext provides.
func (c *conn) executeWriteStatement(ctx context.Context, st engine.Statement) (*engine.ResultSet, error) {
	var cacheOnly, cachedCommand bool
	switch s := st.(type) {
	case *engine.Insert:
		cacheOnly, cachedCommand = s.Cached, s.Cached
	case *engine.DiscardInserts:
		cacheOnly, cachedCommand = true, true
	case *engine.FlushInserts:
		cachedCommand = true
	}
	if c.inTx && cachedCommand {
		return nil, fmt.Errorf("tinysql: cached insert commands require autocommit")
	}
	if !cacheOnly {
		// Close also persists after an attempted storage write.
		c.wrote = true
	}
	if c.srv.db.IsReadOnly() || (c.inTx && c.txReadOnly) {
		return nil, fmt.Errorf("tinysql: write attempted in read-only transaction")
	}
	if c.inTx {
		// ModeAdvancedWAL logs row operations as they happen. Open one WAL
		// transaction for the whole block (lazily, on its first write) so
		// recovery replays it only once this connection commits. Without
		// that grouping every statement was its own committed WAL transaction,
		// and a ROLLBACK left it on disk to be replayed.
		if _, err := c.shadow.BeginAmbientWALTx(); err != nil {
			return nil, err
		}
		c.freezeSavepoints()
		rs, err := engine.Execute(ctx, c.currentDB(), c.tenant, st)
		if err != nil {
			return nil, err
		}
		c.txDirty = true
		return rs, nil
	}

	if err := c.srv.acquireWriter(ctx); err != nil {
		return nil, err
	}
	defer c.srv.releaseWriter()
	// writeMu serializes this write against every other writer for its whole
	// span, mutation and persist alike -- see its doc comment on server.
	// mu.Lock() below is narrower: held only while the statement actually
	// mutates c.srv.db, so a concurrent SELECT (mu.RLock()) is blocked only
	// for that in-memory step, not for the persist() call's disk I/O after
	// it. persist() is still fully serialized against other writers by
	// writeMu, which is what makes releasing mu before calling it safe.
	c.srv.writeMu.Lock()
	defer c.srv.writeMu.Unlock()
	rs, err := c.executeAndLockContent(ctx, st)
	if err != nil {
		return nil, err
	}
	if cacheOnly {
		return rs, nil
	}
	// Fail the statement if it could not be made durable, rather than
	// acknowledging a write that a restart will not find.
	if err := c.srv.persist(); err != nil {
		return nil, err
	}
	return rs, nil
}

// executeAndLockContent runs st against the live database under mu.Lock(),
// releasing it as soon as engine.Execute returns rather than leaving it held
// for whatever the caller does afterward (persist()'s disk I/O, notably).
// Run the statement against the live database in every storage mode,
// ModeWAL included: the engine appends it to the WAL itself and rolls the
// statement back if that append fails, so the log still leads the change.
func (c *conn) executeAndLockContent(ctx context.Context, st engine.Statement) (*engine.ResultSet, error) {
	c.srv.mu.Lock()
	defer c.srv.mu.Unlock()
	return engine.Execute(ctx, c.srv.db, c.tenant, st)
}

type insertResult struct{ id, affected int64 }

func (r insertResult) LastInsertId() (int64, error) { return r.id, nil }
func (r insertResult) RowsAffected() (int64, error) { return r.affected, nil }

func (c *conn) execStatement(ctx context.Context, st engine.Statement) (driver.Result, error) {
	if isWriteStatement(st) {
		rs, err := c.executeWriteStatement(ctx, st)
		if err != nil {
			return nil, err
		}
		// Conflict handling and INSERT SELECT need the executed count.
		// Cached commands report their actual staged, flushed, or discarded rows.
		switch s := st.(type) {
		case *engine.Insert:
			if s.Cached {
				return driver.RowsAffected(affectedRows(rs, "cached")), nil
			}
			if rs != nil && rs.Insert != nil {
				count := int64(rs.Insert.Inserted + rs.Insert.Updated)
				if rs.Insert.Inserted == 0 {
					return driver.RowsAffected(count), nil
				}
				return insertResult{id: rs.Insert.LastID, affected: count}, nil
			}
			if rs != nil {
				return driver.RowsAffected(int64(rs.InsertCount())), nil
			}
			return driver.RowsAffected(int64(len(s.Rows))), nil
		case *engine.FlushInserts:
			return driver.RowsAffected(affectedRows(rs, "inserted")), nil
		case *engine.DiscardInserts:
			return driver.RowsAffected(affectedRows(rs, "discarded")), nil
		case *engine.Update:
			return driver.RowsAffected(affectedRows(rs, "updated")), nil
		case *engine.Delete:
			return driver.RowsAffected(affectedRows(rs, "deleted")), nil
		}
		return driver.RowsAffected(0), nil
	}

	// READS: unter RLock auf aktueller DB
	c.freezeSavepoints()
	if err := c.srv.acquireReader(ctx); err != nil {
		return nil, err
	}
	defer c.srv.releaseReader()
	_, err := engine.ExecuteWithReadGuard(ctx, c.currentDB(), c.tenant, st, &c.srv.mu)
	if err != nil {
		return nil, err
	}
	// no rows affected for pure reads
	return driver.RowsAffected(0), nil
}
