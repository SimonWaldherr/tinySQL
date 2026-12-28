//go:build cgo

// Package main implements tinySQL's handle-based C ABI. One static archive or
// shared library serves the Swift package, the Python and Rust bindings and
// any other C-compatible host; include/tinysql.h documents the contract.
package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	tsql "github.com/SimonWaldherr/tinySQL"
	tsqldriver "github.com/SimonWaldherr/tinySQL/driver"
	native "github.com/SimonWaldherr/tinySQL/internal/driver"
	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/sqlbind"
	"github.com/SimonWaldherr/tinySQL/sqlutil"
)

// abiVersion increases whenever functions are added to include/tinysql.h.
// Existing functions keep their signatures and response shapes.
const abiVersion = 3

type database struct {
	mu     sync.Mutex
	db     *tsql.DB
	pool   *sql.DB
	conn   *sql.Conn // Pin the connection so SQL transactions span calls.
	closed bool
}

// response is encoded by appendResponse. Rows hold driver values (int64,
// float64, bool, string, []byte, time.Time or nil); the encoder applies the
// ABI's tagging for doubles and BLOBs.
type response struct {
	Error        string
	Handle       uint64
	Columns      []string
	Rows         [][]any
	RowsAffected int64
	Statements   int
	// InTransaction is reported after statements: true while the handle's
	// pinned connection is inside BEGIN ... COMMIT/ROLLBACK.
	InTransaction bool
	Version       string
	ABI           int
}

var databases = struct {
	sync.Mutex
	next    uint64
	entries map[uint64]*database
}{entries: make(map[uint64]*database)}

// openOptions is the JSON accepted by TinySQLDatabaseOpenWithOptions.
type openOptions struct {
	Path                 string `json:"path"`
	Mode                 string `json:"mode"`
	ReadOnly             bool   `json:"readOnly"`
	MaxMemoryBytes       int64  `json:"maxMemoryBytes"`
	SyncOnMutate         bool   `json:"syncOnMutate"`
	CompressFiles        bool   `json:"compressFiles"`
	CheckpointEvery      uint64 `json:"checkpointEvery"`
	CheckpointIntervalMs int64  `json:"checkpointIntervalMs"`
	CheckpointMaxBytes   int64  `json:"checkpointMaxBytes"`
	WALSync              string `json:"walSync"`
	EncryptionKey        string `json:"encryptionKey"` // base64, 32 bytes
}

func openDatabase(path string) (response, error) {
	if path == "" {
		return register(tsql.NewDB())
	}
	db, err := loadSnapshot(path)
	if err != nil {
		return response{}, err
	}
	return register(db)
}

func openWithOptions(input string) (response, error) {
	var options openOptions
	if strings.TrimSpace(input) != "" {
		dec := json.NewDecoder(strings.NewReader(input))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&options); err != nil {
			return response{}, fmt.Errorf("options: %w", err)
		}
		if dec.More() {
			return response{}, errors.New("options must contain one JSON object")
		}
	}
	db, err := openStorage(options)
	if err != nil {
		return response{}, err
	}
	return register(db)
}

func openStorage(o openOptions) (*tsql.DB, error) {
	mode := strings.ToLower(strings.TrimSpace(o.Mode))
	if mode == "" {
		if o.Path == "" {
			mode = "memory"
		} else {
			mode = "snapshot"
		}
	}
	if mode == "snapshot" {
		if o.Path == "" {
			return nil, errors.New("snapshot mode requires a path")
		}
		db, err := loadSnapshot(o.Path)
		if err != nil {
			return nil, err
		}
		if o.ReadOnly {
			db.SetReadOnly(true)
		}
		return db, nil
	}
	storageMode, err := tsql.ParseStorageMode(mode)
	if err != nil {
		return nil, err
	}
	if storageMode == tsql.ModeMemory {
		if o.Path != "" {
			return nil, errors.New("memory mode does not take a path; use mode \"snapshot\" to load one")
		}
		db := tsql.NewDB()
		if o.ReadOnly {
			db.SetReadOnly(true)
		}
		return db, nil
	}
	if o.Path == "" {
		return nil, fmt.Errorf("mode %q requires a path", mode)
	}
	cfg := tsql.DefaultStorageConfig(storageMode)
	cfg.Path = o.Path
	cfg.ReadOnly = o.ReadOnly
	cfg.SyncOnMutate = o.SyncOnMutate
	cfg.CompressFiles = o.CompressFiles
	if o.MaxMemoryBytes > 0 {
		cfg.MaxMemoryBytes = o.MaxMemoryBytes
	}
	if o.CheckpointEvery > 0 {
		cfg.CheckpointEvery = o.CheckpointEvery
	}
	if o.CheckpointIntervalMs > 0 {
		cfg.CheckpointInterval = time.Duration(o.CheckpointIntervalMs) * time.Millisecond
	}
	if o.CheckpointMaxBytes != 0 {
		cfg.CheckpointMaxBytes = o.CheckpointMaxBytes
	}
	if o.WALSync != "" {
		if cfg.WALSync, err = tsql.ParseWALSyncMode(o.WALSync); err != nil {
			return nil, err
		}
	}
	if o.EncryptionKey != "" {
		if cfg.EncryptionKey, err = base64.StdEncoding.DecodeString(o.EncryptionKey); err != nil {
			return nil, fmt.Errorf("encryptionKey: %w", err)
		}
	}
	return tsql.OpenDB(cfg)
}

// register binds a pinned database/sql connection to db and returns a new
// handle. It takes ownership of db, including on error.
func register(db *tsql.DB) (response, error) {
	pool, err := tsqldriver.OpenWithDB(db)
	if err != nil {
		_ = db.Close()
		return response{}, err
	}
	pool.SetMaxOpenConns(1)
	conn, err := pool.Conn(context.Background())
	if err != nil {
		_ = pool.Close()
		_ = db.Close()
		return response{}, err
	}
	databases.Lock()
	defer databases.Unlock()
	// Never reuse an ID, including after overflow, so stale handles stay invalid.
	if databases.next == ^uint64(0) {
		_ = conn.Close()
		_ = pool.Close()
		_ = db.Close()
		return response{}, errors.New("database handle space exhausted")
	}
	databases.next++
	id := databases.next
	databases.entries[id] = &database{db: db, pool: pool, conn: conn}
	return response{Handle: id}, nil
}

func loadSnapshot(path string) (loaded *tsql.DB, err error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer errutil.Close(file, &err, "close snapshot file")
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("snapshot must be a regular file")
	}
	var reader io.Reader = file
	if strings.HasSuffix(strings.ToLower(path), ".gz") {
		compressed, err := gzip.NewReader(file)
		if err != nil {
			return nil, err
		}
		defer errutil.Close(compressed, &err, "close compressed snapshot")
		reader = compressed
	}
	buffered := bufio.NewReader(reader)
	if _, err := buffered.Peek(1); err != nil {
		return nil, fmt.Errorf("empty or unreadable snapshot: %w", err)
	}
	// Loading through a reader deliberately avoids LoadFromFile's implicit
	// WAL attachment, which would mutate snapshots (including app resources).
	db, err := tsql.LoadFromReader(buffered)
	if err != nil {
		return nil, err
	}
	// The snapshot decoder may stop before the gzip trailer. Drain the reader
	// to validate the checksum and detect truncated compressed snapshots.
	if _, err := io.Copy(io.Discard, buffered); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("snapshot integrity: %w", err)
	}
	return db, nil
}

func withDatabase(id uint64, fn func(*database) (response, error)) (response, error) {
	databases.Lock()
	db := databases.entries[id]
	databases.Unlock()
	if db == nil {
		return response{}, errors.New("invalid or closed database handle")
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return response{}, errors.New("database is closed")
	}
	return fn(db)
}

func closeDatabase(id uint64) (response, error) {
	return withDatabase(id, func(d *database) (response, error) {
		d.closed = true
		databases.Lock()
		delete(databases.entries, id)
		databases.Unlock()
		// Closing the pinned connection releases any pending transaction
		// resources; closing the database flushes durable storage modes.
		return response{}, errors.Join(d.conn.Close(), d.pool.Close(), d.db.Close())
	})
}

func decodeParameters(input string) ([]any, error) {
	if input == "" || input == "[]" {
		return nil, nil
	}
	if strings.HasPrefix(strings.TrimLeft(input, " \t\r\n"), "{") {
		dec := json.NewDecoder(strings.NewReader(input))
		dec.UseNumber()
		args, err := readNamedParameters(dec)
		if err == nil {
			err = requireParameterJSONEnd(dec)
		}
		if err != nil {
			return nil, fmt.Errorf("parameters: %w", err)
		}
		return args, nil
	}
	var values []any
	if err := decodeParameterJSON(input, &values); err != nil {
		return nil, fmt.Errorf("parameters: %w", err)
	}
	if values == nil {
		return nil, errors.New("parameters must be a JSON array")
	}
	if err := convertParameters(values); err != nil {
		return nil, err
	}
	return values, nil
}

// decodeBatch accepts a JSON array of parameter arrays or named objects.
func decodeBatch(input string) ([][]any, error) {
	batch := strings.TrimLeft(input, " \t\r\n")
	if strings.HasPrefix(batch, "[") && strings.HasPrefix(strings.TrimLeft(batch[1:], " \t\r\n"), "{") {
		return decodeNamedBatch(input)
	}

	var sets [][]any
	if err := decodeParameterJSON(input, &sets); err != nil {
		return nil, fmt.Errorf("parameters: %w", err)
	}
	if sets == nil {
		return nil, errors.New("batch parameters must be a JSON array of arrays")
	}
	for i, set := range sets {
		if set == nil {
			return nil, fmt.Errorf("row %d: parameters must be a JSON array", i)
		}
		if err := convertParameters(set); err != nil {
			return nil, fmt.Errorf("row %d %w", i, err)
		}
	}
	return sets, nil
}

func decodeParameterJSON(input string, target any) error {
	dec := json.NewDecoder(strings.NewReader(input))
	dec.UseNumber()
	if err := dec.Decode(target); err != nil {
		return err
	}
	return requireParameterJSONEnd(dec)
}

func requireParameterJSONEnd(dec *json.Decoder) error {
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); err != io.EOF {
		return errors.New("expected a single JSON value")
	}
	return nil
}

func decodeNamedBatch(input string) ([][]any, error) {
	dec := json.NewDecoder(strings.NewReader(input))
	dec.UseNumber()
	if _, err := dec.Token(); err != nil { // Opening bracket checked by decodeBatch.
		return nil, err
	}
	var sets [][]any
	for dec.More() {
		args, err := readNamedParameters(dec)
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", len(sets), err)
		}
		sets = append(sets, args)
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	return sets, requireParameterJSONEnd(dec)
}

func readNamedParameters(dec *json.Decoder) ([]any, error) {
	open, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if open != json.Delim('{') {
		return nil, errors.New("named parameters must be a JSON object")
	}
	names := make(map[string]struct{})
	var args []any
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return nil, err
		}
		name := key.(string) // The decoder validates JSON object keys.
		if name == "" {
			return nil, errors.New("parameter name must not be empty")
		}
		if _, exists := names[name]; exists {
			return nil, fmt.Errorf("more than one argument for named parameter %q", name)
		}
		names[name] = struct{}{}
		var raw any
		if err := dec.Decode(&raw); err != nil {
			return nil, fmt.Errorf("parameter %q: %w", name, err)
		}
		value, err := convertParameter(raw)
		if err != nil {
			return nil, fmt.Errorf("parameter %q: %w", name, err)
		}
		args = append(args, sql.Named(name, value))
	}
	_, err = dec.Token()
	return args, err
}

func convertParameters(values []any) error {
	for i, value := range values {
		converted, err := convertParameter(value)
		if err != nil {
			return fmt.Errorf("parameter %d: %w", i, err)
		}
		values[i] = converted
	}
	return nil
}

func convertParameter(value any) (any, error) {
	switch v := value.(type) {
	case nil, string, bool:
		return v, nil
	case json.Number:
		if strings.ContainsAny(string(v), ".eE") {
			return v.Float64()
		}
		return v.Int64()
	case map[string]any:
		if len(v) == 1 {
			if real, ok := v["real"].(json.Number); ok {
				return real.Float64()
			}
			if blob, ok := v["blob"].(string); ok {
				return base64.StdEncoding.DecodeString(blob)
			}
		}
		return nil, errors.New("expected a real or base64 blob object")
	default:
		return nil, errors.New("unsupported value")
	}
}

// statementMode selects the database/sql entry point for one call.
type statementMode int

const (
	modeExec statementMode = iota
	modeQuery
	modeAuto
)

func runSQL(id uint64, query, parameters string, mode statementMode) (response, error) {
	args, err := decodeParameters(parameters)
	if err != nil {
		return response{}, err
	}
	if mode == modeAuto {
		mode = modeExec
		if returnsRows(query) {
			mode = modeQuery
		}
	}
	return withStatement(id, func(d *database) (response, error) {
		if mode == modeExec {
			result, err := d.conn.ExecContext(context.Background(), query, args...)
			if err != nil {
				return response{}, err
			}
			count, err := result.RowsAffected()
			return response{RowsAffected: count}, err
		}
		return queryRows(d.conn, query, args)
	})
}

// withStatement runs fn like withDatabase and reports the transaction state
// afterwards, including when fn fails part-way through a script or batch.
func withStatement(id uint64, fn func(*database) (response, error)) (response, error) {
	return withDatabase(id, func(d *database) (response, error) {
		r, err := fn(d)
		return d.withTransactionState(r), err
	})
}

// withTransactionState records whether the pinned connection is inside a
// transaction, so hosts can mirror SQL-level BEGIN/COMMIT/ROLLBACK.
func (d *database) withTransactionState(r response) response {
	_ = d.conn.Raw(func(driverConn any) error {
		if state, ok := driverConn.(interface{ InTransaction() bool }); ok {
			r.InTransaction = state.InTransaction()
		}
		return nil
	})
	return r
}

func queryRows(conn *sql.Conn, query string, args []any) (out response, err error) {
	// The handle owns a pinned tinySQL connection. Drain its driver rows
	// under one Raw call instead of locking and scanning each row again.
	err = conn.Raw(func(raw any) error {
		c := raw.(interface {
			driver.QueryerContext
			driver.NamedValueChecker
		})
		params := make([]driver.NamedValue, len(args))
		for i, value := range args {
			arg := &params[i]
			arg.Ordinal, arg.Value = i+1, value
			if named, ok := value.(sql.NamedArg); ok {
				// Preserve database/sql's validation before the driver sees it.
				if first, _ := utf8.DecodeRuneInString(named.Name); !unicode.IsLetter(first) {
					return fmt.Errorf("name %q does not begin with a letter", named.Name)
				}
				arg.Name, arg.Value = named.Name, named.Value
			}
			if err := c.CheckNamedValue(arg); err != nil {
				return err
			}
		}
		rows, err := c.QueryContext(context.Background(), query, params)
		if err != nil {
			return err
		}
		out, err = collectRows(rows)
		return err
	})
	return out, err
}

func collectRows(rows driver.Rows) (out response, err error) {
	defer errutil.Close(rows, &err, "close query rows")
	columns := rows.Columns()
	result := response{Columns: columns}
	// Grow in whole-row blocks so scanning a new row never copies earlier
	// cells. Start small for single-row lookups and cap the block size for
	// wide projections. Publish only the populated part of the last block.
	width := len(columns)
	values := make([]driver.Value, width)
	var blocks [][]any
	var block []any
	count := 0
	blockRows := 1
	for {
		if err := rows.Next(values); err == io.EOF {
			break
		} else if err != nil {
			return response{}, err
		}
		if len(block) == 0 && width > 0 {
			block = make([]any, blockRows*width)
			blocks = append(blocks, block)
			blockRows = min(blockRows*4, max(1, 2048/width))
		}
		// tinySQL's driverResultValue already returns owned BLOBs.
		for i, value := range values {
			block[i] = value
		}
		block = block[width:]
		count++
	}
	if width > 0 && count > 0 {
		result.Rows = make([][]any, 0, count)
		for _, cells := range blocks {
			for len(cells) > 0 && len(result.Rows) < count {
				result.Rows = append(result.Rows, cells[:width:width])
				cells = cells[width:]
			}
		}
	}
	return result, nil
}

// executeBatch prepares sql once and executes it for every parameter set.
func executeBatch(id uint64, query, parameters string) (response, error) {
	sets, err := decodeBatch(parameters)
	if err != nil {
		return response{}, err
	}
	return withStatement(id, func(d *database) (response, error) {
		return runBatch(d, query, len(sets), func(i int) []any { return sets[i] })
	})
}

func runBatch(d *database, query string, count int, argsAt func(int) []any) (out response, err error) {
	if used, err := native.TryInsertBatch(d.conn, query, count, argsAt); err != nil {
		return response{}, err
	} else if used {
		return response{RowsAffected: int64(count), Statements: count}, nil
	}
	ctx := context.Background()
	stmt, err := d.conn.PrepareContext(ctx, query)
	if err != nil {
		return response{}, err
	}
	defer errutil.Close(stmt, &err, "close batch statement")
	var total int64
	for i := range count {
		result, err := stmt.ExecContext(ctx, argsAt(i)...)
		if err != nil {
			return response{}, fmt.Errorf("row %d: %w", i, err)
		}
		if affected, err := result.RowsAffected(); err == nil && affected > 0 {
			total += affected
		}
	}
	return response{RowsAffected: total, Statements: count}, nil
}

// executeScript runs every statement of script on the pinned connection, so
// BEGIN/COMMIT inside the script behave as they do across separate calls.
func executeScript(id uint64, script string) (response, error) {
	statements := sqlutil.SplitStatements(script)
	return withStatement(id, func(d *database) (response, error) {
		var total int64
		for i, statement := range statements {
			result, err := d.conn.ExecContext(context.Background(), statement)
			if err != nil {
				return response{}, fmt.Errorf("statement %d: %w", i+1, err)
			}
			if count, err := result.RowsAffected(); err == nil && count > 0 {
				total += count
			}
		}
		return response{RowsAffected: total, Statements: len(statements)}, nil
	})
}

// returnsRows decides whether a statement is run through QueryContext. The
// query path also executes statements without rows correctly; classifying
// a write as a query only loses its affected-row count.
func returnsRows(query string) bool {
	word, rest := firstWord(query)
	switch word {
	case "INSERT", "UPDATE", "DELETE", "REPLACE", "UPSERT":
		return containsWord(rest, "RETURNING")
	case "FLUSH", "DISCARD":
		next, _ := firstWord(rest)
		return next != "INSERTS"
	case "CREATE", "DROP", "ALTER", "BEGIN", "COMMIT", "ROLLBACK", "END", "START",
		"SAVEPOINT", "RELEASE", "REFRESH", "GRANT", "REVOKE", "TRUNCATE", "SET":
		return false
	default:
		// SELECT, WITH, VALUES, EXPLAIN, PRAGMA, CALL, ANALYZE and bare table
		// names all produce rows.
		return true
	}
}

// firstWord returns the upper-cased first keyword after comments,
// whitespace and opening parentheses, plus the remaining text.
func firstWord(query string) (string, string) {
	i := 0
	for i < len(query) {
		if end := sqlbind.SkipOpaque(query, i); end > i && query[i] != '\'' && query[i] != '"' && query[i] != '`' {
			i = end
			continue
		}
		switch query[i] {
		case ' ', '\t', '\n', '\r', '\f', '\v', '(':
			i++
			continue
		}
		break
	}
	start := i
	for i < len(query) && isWordByte(query[i]) {
		i++
	}
	return strings.ToUpper(query[start:i]), query[i:]
}

func containsWord(text, word string) bool {
	for i := 0; i < len(text); {
		if end := sqlbind.SkipOpaque(text, i); end > i {
			i = end
			continue
		}
		if !isWordByte(text[i]) {
			i++
			continue
		}
		start := i
		for i < len(text) && isWordByte(text[i]) {
			i++
		}
		if (start == 0 || text[start-1] != ':') && strings.EqualFold(text[start:i], word) {
			return true
		}
	}
	return false
}

func isWordByte(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= 0x80
}

func saveDatabase(id uint64, path string) (response, error) {
	if path == "" {
		return response{}, errors.New("snapshot path must not be empty")
	}
	return withDatabase(id, func(d *database) (response, error) {
		return response{}, tsql.SaveToFile(d.db, path)
	})
}

func syncDatabase(id uint64) (response, error) {
	return withDatabase(id, func(d *database) (response, error) {
		return response{}, d.db.Sync()
	})
}

func info() (response, error) {
	return response{Version: tsql.Version(), ABI: abiVersion}, nil
}

// A failed JSON encoding must be an error response, never an empty C string.
func encodeResponse(fn func() (response, error)) (encoded []byte) {
	defer func() {
		if p := recover(); p != nil {
			encoded = appendError(nil, fmt.Sprintf("tinySQL panic: %v", p))
		}
	}()
	value, err := fn()
	if err != nil {
		// An error response carries no result, only the transaction state.
		return appendResponseError(nil, err.Error(), value.InTransaction)
	}
	encoded, err = appendResponse(make([]byte, 0, responseCapacity(value)), value)
	if err != nil {
		return appendError(nil, "encode result: "+err.Error())
	}
	return encoded
}

// Account for variable-length payloads before encoding. Repeated growth
// otherwise copies the entire JSON prefix for each new allocation. Small
// scalar estimates keep this pass cheaper than formatting each cell twice.
func responseCapacity(r response) int {
	size := 64
	for _, col := range r.Columns {
		size += len(col) + 3
	}
	for _, row := range r.Rows {
		size += 3
		for _, cell := range row {
			switch v := cell.(type) {
			case []byte:
				size += base64.StdEncoding.EncodedLen(len(v)) + 12
			case string:
				size += len(v) + 3
			case float64:
				size += 20
			default:
				size += 6
			}
		}
	}
	return size
}

func appendError(dst []byte, message string) []byte {
	return appendResponseError(dst, message, false)
}

func appendResponseError(dst []byte, message string, inTransaction bool) []byte {
	if message == "" {
		message = "unknown error"
	}
	dst = append(dst, `{"error":`...)
	dst = appendJSONString(dst, message)
	if inTransaction {
		dst = append(dst, `,"inTransaction":true`...)
	}
	return append(dst, '}')
}

// appendResponse writes the response object. Zero fields are omitted, which
// matches the shapes documented in include/tinysql.h.
func appendResponse(dst []byte, r response) ([]byte, error) {
	if r.Error != "" {
		return appendResponseError(dst, r.Error, r.InTransaction), nil
	}
	dst = append(dst, '{')
	first := true
	field := func(name string) {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = append(dst, '"')
		dst = append(dst, name...)
		dst = append(dst, '"', ':')
	}
	if r.Handle != 0 {
		field("handle")
		dst = appendUint(dst, r.Handle)
	}
	if len(r.Columns) > 0 {
		field("columns")
		dst = append(dst, '[')
		for i, column := range r.Columns {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendJSONString(dst, column)
		}
		dst = append(dst, ']')
	}
	if len(r.Rows) > 0 {
		field("rows")
		dst = append(dst, '[')
		var err error
		for i, row := range r.Rows {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, '[')
			for j, value := range row {
				if j > 0 {
					dst = append(dst, ',')
				}
				if dst, err = appendValue(dst, value); err != nil {
					return nil, err
				}
			}
			dst = append(dst, ']')
		}
		dst = append(dst, ']')
	}
	if r.RowsAffected != 0 {
		field("rowsAffected")
		dst = appendInt(dst, r.RowsAffected)
	}
	if r.Statements != 0 {
		field("statements")
		dst = appendInt(dst, int64(r.Statements))
	}
	if r.InTransaction {
		field("inTransaction")
		dst = append(dst, "true"...)
	}
	if r.Version != "" {
		field("version")
		dst = appendJSONString(dst, r.Version)
	}
	if r.ABI != 0 {
		field("abi")
		dst = appendInt(dst, int64(r.ABI))
	}
	return append(dst, '}'), nil
}

// appendValue encodes one result cell. Doubles are tagged as {"real":n} so
// integral values keep their type; BLOBs are {"blob":"base64"}.
func appendValue(dst []byte, value any) ([]byte, error) {
	switch v := value.(type) {
	case nil:
		return append(dst, "null"...), nil
	case int64:
		return appendInt(dst, v), nil
	case int:
		return appendInt(dst, int64(v)), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("unsupported non-finite REAL value %v", v)
		}
		dst = append(dst, `{"real":`...)
		dst = appendFloat(dst, v)
		return append(dst, '}'), nil
	case bool:
		if v {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	case string:
		return appendJSONString(dst, v), nil
	case []byte:
		dst = append(dst, `{"blob":"`...)
		dst = base64.StdEncoding.AppendEncode(dst, v)
		return append(dst, `"}`...), nil
	case time.Time:
		return appendJSONString(dst, v.Format(time.RFC3339Nano)), nil
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return append(dst, encoded...), nil
	}
}
