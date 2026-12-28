//go:build js && wasm

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"syscall/js"
	"time"
	"unicode"

	tinysql "github.com/SimonWaldherr/tinySQL"
	proceduredemo "github.com/SimonWaldherr/tinySQL/demos/procedures"
	"github.com/SimonWaldherr/tinySQL/exporter"
)

const (
	defaultTenant        = "default"
	defaultQueryTimeout  = 30 * time.Second
	defaultMultiTimeout  = 60 * time.Second
	defaultImportTimeout = 60 * time.Second
	maxSQLBytes          = 256 * 1024
	maxMultiStatements   = 50
	maxImportBytes       = 64 * 1024 * 1024
	maxSnapshotBytes     = 256 * 1024 * 1024
	queryCacheSize       = 256
)

var (
	db         *tinysql.DB
	tenant     = defaultTenant
	queryCache *tinysql.QueryCache
	telemetry  = newRuntimeMonitor()

	// lastResult caches the most recent query result for client-side export.
	lastResult      *tinysql.ResultSet
	lastQueryDurMs  float64
	lastResultPager resultPager
)

func main() {
	c := make(chan struct{})

	db = tinysql.NewDB()
	queryCache = tinysql.NewQueryCache(queryCacheSize)
	registerDemoStoredProcedures()
	startJobScheduler()

	js.Global().Set("importFile", js.FuncOf(importFile))
	js.Global().Set("executeQuery", js.FuncOf(executeQuery))
	js.Global().Set("executeQueryStream", js.FuncOf(executeQueryStream))
	js.Global().Set("analyzeQueryStream", js.FuncOf(analyzeQueryStream))
	js.Global().Set("cancelQueryStream", js.FuncOf(cancelQueryStream))
	js.Global().Set("executeMulti", js.FuncOf(executeMulti))
	js.Global().Set("getResultPage", js.FuncOf(getResultPage))
	js.Global().Set("clearDatabase", js.FuncOf(clearDatabase))
	js.Global().Set("dropTable", js.FuncOf(dropTable))
	js.Global().Set("listTables", js.FuncOf(listTables))
	js.Global().Set("exportResults", js.FuncOf(exportResults))
	js.Global().Set("getTableSchema", js.FuncOf(getTableSchema))
	js.Global().Set("exportDatabase", js.FuncOf(exportDatabase))
	js.Global().Set("exportDatabaseBytes", js.FuncOf(exportDatabaseBytes))
	js.Global().Set("importDatabase", js.FuncOf(importDatabase))
	js.Global().Set("importDatabaseBytes", js.FuncOf(importDatabaseBytes))
	js.Global().Set("validateDatabaseBytes", js.FuncOf(validateDatabaseBytes))
	js.Global().Set("getRuntimeStatus", js.FuncOf(getRuntimeStatus))
	js.Global().Set("setRuntimeIdentity", js.FuncOf(setRuntimeIdentity))

	println("TinySQL Query Files WASM initialized!")
	<-c
}

func registerDemoStoredProcedures() {
	if err := proceduredemo.Register(); err != nil {
		println("Failed to register stored procedure demos:", err.Error())
	}
}

// startJobScheduler (re)starts CREATE JOB execution against the current db.
// Without a running scheduler, scheduled jobs stay registered in the catalog
// but never fire; call this after every reassignment of the package-level db.
func startJobScheduler() {
	if err := tinysql.StartJobScheduler(db, tenant); err != nil {
		println("Failed to start job scheduler:", err.Error())
	}
}

func jsErr(msg string) map[string]interface{} {
	return map[string]interface{}{"success": false, "error": msg}
}

func trackRuntimeRequest(kind string, fn func() interface{}) (response interface{}) {
	request := telemetry.begin(kind)
	defer func() {
		success := false
		timedOut := false
		if payload, ok := response.(map[string]interface{}); ok {
			success, _ = payload["success"].(bool)
			if message, ok := payload["error"].(string); ok {
				timedOut = strings.Contains(strings.ToLower(message), "timeout") || strings.Contains(strings.ToLower(message), "deadline exceeded")
			}
		}
		telemetry.finish(request, success, timedOut)
	}()
	return fn()
}

func getRuntimeStatus(this js.Value, args []js.Value) interface{} {
	return telemetry.snapshot(db, tenant, queryCache)
}

func setRuntimeIdentity(this js.Value, args []js.Value) interface{} {
	userID := "local-browser"
	sessionID := ""
	if len(args) > 0 {
		userID = args[0].String()
	}
	if len(args) > 1 {
		sessionID = args[1].String()
	}
	telemetry.setIdentity(userID, sessionID)
	return map[string]interface{}{"success": true, "userId": userID, "sessionId": sessionID, "mode": "local-single-user"}
}

func normalizeSQLInput(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", fmt.Errorf("SQL must not be empty")
	}
	if len(raw) > maxSQLBytes {
		return "", fmt.Errorf("SQL exceeds max size (%d bytes)", maxSQLBytes)
	}
	return raw, nil
}

func executeSQLText(sqlText string) (*tinysql.ResultSet, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultQueryTimeout)
	defer cancel()
	result, err := executeSQLTextWithContext(ctx, sqlText)
	if errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("Query timeout after %s", defaultQueryTimeout)
	}
	return result, err
}

// executeSQLTextWithContext shares the compiled-query path while letting a
// caller own cancellation and a larger operation-wide deadline.
func executeSQLTextWithContext(ctx context.Context, sqlText string) (*tinysql.ResultSet, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	compiled, err := queryCache.Compile(sqlText)
	if err != nil {
		return nil, fmt.Errorf("Parse error: %w", err)
	}

	result, err := tinysql.ExecuteCompiled(ctx, db, tenant, compiled)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("Execute error: %w", err)
	}
	return result, nil
}

func resultRowsToJS(columns []string, rows []tinysql.Row) []interface{} {
	safeRows := make([]interface{}, 0, len(rows))
	keys := resultColumnKeys(columns)
	for _, row := range rows {
		safeRows = append(safeRows, resultRowToJS(columns, keys, row))
	}
	return safeRows
}

// TinySQL rows use lowercase map keys; compute them once per result rather
// than lowercasing each column name for every row in a page or stream.
func resultColumnKeys(columns []string) []string {
	keys := make([]string, len(columns))
	for i, column := range columns {
		keys[i] = strings.ToLower(column)
	}
	return keys
}

func resultRowToJS(columns, keys []string, row tinysql.Row) map[string]interface{} {
	out := make(map[string]interface{}, len(columns))
	for i, col := range columns {
		out[col] = resultValueForJS(row[keys[i]])
	}
	return out
}

// Keep pagination, streamed previews and the byte limit on the same set of
// JS-compatible values. In particular, BLOBs have a textual preview.
func resultValueForJS(value any) any {
	switch value.(type) {
	case nil, string, int, int32, int64, float32, float64, bool:
		return value
	default:
		return fmt.Sprint(value)
	}
}

func successResultPayload(result *tinysql.ResultSet, statementsRun int) map[string]interface{} {
	if result == nil {
		payload := map[string]interface{}{
			"success":    true,
			"columns":    []interface{}{},
			"rows":       []interface{}{},
			"durationMs": lastQueryDurMs,
		}
		if statementsRun > 0 {
			payload["statementsRun"] = statementsRun
		}
		return payload
	}

	page := lastResultPager.page(result, 0, defaultResultPageSize, "", "", "asc")
	payload := map[string]interface{}{
		"success":      true,
		"columns":      stringsToInterfaces(result.Cols),
		"rows":         resultRowsToJS(result.Cols, page.Rows),
		"totalRows":    page.TotalRows,
		"filteredRows": page.FilteredRows,
		"pageOffset":   page.Offset,
		"pageLimit":    page.Limit,
		"serverPaged":  true,
		"durationMs":   lastQueryDurMs,
	}
	if statementsRun > 0 {
		payload["statementsRun"] = statementsRun
	}
	return payload
}

// getResultPage filters, sorts, and pages the latest query result inside Go.
// This avoids materializing thousands of row objects across syscall/js when
// the browser can only render a small page at a time.
func getResultPage(this js.Value, args []js.Value) interface{} {
	if lastResult == nil {
		return jsErr("No query result available")
	}

	offset := 0
	limit := defaultResultPageSize
	filterText := ""
	sortColumn := ""
	sortDirection := "asc"
	if len(args) > 0 {
		offset = args[0].Int()
	}
	if len(args) > 1 {
		limit = args[1].Int()
	}
	if len(args) > 2 {
		filterText = args[2].String()
	}
	if len(args) > 3 {
		sortColumn = args[3].String()
	}
	if len(args) > 4 {
		sortDirection = args[4].String()
	}

	page := lastResultPager.page(lastResult, offset, limit, filterText, sortColumn, sortDirection)
	return map[string]interface{}{
		"success":      true,
		"columns":      stringsToInterfaces(lastResult.Cols),
		"rows":         resultRowsToJS(lastResult.Cols, page.Rows),
		"totalRows":    page.TotalRows,
		"filteredRows": page.FilteredRows,
		"pageOffset":   page.Offset,
		"pageLimit":    page.Limit,
	}
}

// importFile imports a file (CSV, JSON, XML) into the database.
func importFile(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("import", func() interface{} { return importFileRequest(this, args) })
}

func importFileRequest(this js.Value, args []js.Value) interface{} {
	if len(args) < 3 {
		return jsErr("Usage: importFile(fileName, fileContent, tableName)")
	}

	fileName := strings.TrimSpace(args[0].String())
	fileContent := args[1].String()
	tableName := strings.TrimSpace(args[2].String())
	if len(fileContent) > maxImportBytes {
		return jsErr(fmt.Sprintf("Import exceeds max size (%d MiB)", maxImportBytes/(1024*1024)))
	}
	if tableName == "" {
		tableName = "table"
	}

	lowerName := strings.ToLower(fileName)
	ext := ""
	if idx := strings.LastIndex(lowerName, "."); idx != -1 {
		ext = lowerName[idx:]
	}

	ctx, cancel := context.WithTimeout(context.Background(), defaultImportTimeout)
	defer cancel()

	opts := &tinysql.FuzzyImportOptions{
		ImportOptions: &tinysql.ImportOptions{
			CreateTable:    true,
			Truncate:       false,
			HeaderMode:     "auto",
			TypeInference:  true,
			TableName:      tableName,
			MaxInputBytes:  maxImportBytes,
			MaxRecordBytes: maxImportBytes,
		},
		SkipInvalidRows:    true,
		TrimWhitespace:     true,
		FixQuotes:          true,
		CoerceTypes:        true,
		AllowMixedTypes:    true,
		MaxSkippedRows:     100,
		FuzzyJSON:          true,
		RemoveInvalidChars: true,
		AutoFixDelimiters:  true,
	}

	reader := strings.NewReader(fileContent)
	var impResult *tinysql.ImportResult
	var err error

	switch {
	case ext == ".csv" || ext == ".tsv" || ext == ".txt":
		impResult, err = tinysql.FuzzyImportCSV(ctx, db, tenant, tableName, reader, opts)
	case ext == ".json" || ext == ".jsonl" || ext == ".ndjson":
		if strings.HasSuffix(lowerName, ".graph.json") ||
			strings.HasSuffix(lowerName, ".routinggraph.json") ||
			strings.HasSuffix(lowerName, ".routing-graph.json") ||
			strings.HasSuffix(lowerName, ".routing_graph.json") {
			impResult, err = tinysql.ImportRoutingGraph(ctx, db, tenant, tableName, reader, opts.ImportOptions)
		} else {
			impResult, err = tinysql.FuzzyImportJSON(ctx, db, tenant, tableName, reader, opts)
		}
	case ext == ".toml":
		impResult, err = tinysql.ImportTOML(ctx, db, tenant, tableName, reader, opts.ImportOptions)
	case ext == ".yaml" || ext == ".yml":
		impResult, err = tinysql.ImportYAML(ctx, db, tenant, tableName, reader, opts.ImportOptions)
	case ext == ".geojson":
		impResult, err = tinysql.ImportGeoJSON(ctx, db, tenant, tableName, reader, opts.ImportOptions)
	case ext == ".topojson":
		impResult, err = tinysql.ImportTopoJSON(ctx, db, tenant, tableName, reader, opts.ImportOptions)
	case ext == ".kml":
		impResult, err = tinysql.ImportKML(ctx, db, tenant, tableName, reader, opts.ImportOptions)
	case ext == ".osm" || strings.HasSuffix(lowerName, ".osm.xml"):
		impResult, err = tinysql.ImportOSM(ctx, db, tenant, tableName, reader, opts.ImportOptions)
	case ext == ".rg" || ext == ".routinggraph" || ext == ".routing-graph" || ext == ".routing_graph":
		impResult, err = tinysql.ImportRoutingGraph(ctx, db, tenant, tableName, reader, opts.ImportOptions)
	case ext == ".xml":
		xmlRows, xmlErr := parseSimpleXML(fileContent)
		if xmlErr != nil {
			return jsErr("XML parse error: " + xmlErr.Error())
		}
		jsonBytes, encodeErr := json.Marshal(xmlRows)
		if encodeErr != nil {
			return jsErr("XML conversion failed: " + encodeErr.Error())
		}
		impResult, err = tinysql.FuzzyImportJSON(ctx, db, tenant, tableName, bytes.NewReader(jsonBytes), opts)
	default:
		return jsErr("Unsupported file format: " + ext + ". Supported: .csv, .tsv, .txt, .json, .jsonl, .ndjson, .yaml, .yml, .toml, .xml, .geojson, .topojson, .kml, .osm, .rg")
	}

	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return jsErr("Import timeout after " + defaultImportTimeout.String())
		}
		return jsErr("Import failed: " + err.Error())
	}
	if impResult == nil {
		return jsErr("Import failed: no result returned")
	}

	warnings := []string{}
	if len(impResult.Errors) > 0 {
		for i, errMsg := range impResult.Errors {
			if i >= 10 {
				warnings = append(warnings, "... and more")
				break
			}
			warnings = append(warnings, errMsg)
		}
	}

	columns := []string{}
	if impResult.ColumnNames != nil {
		columns = impResult.ColumnNames
	}
	delimiter := ","
	if impResult.Delimiter != 0 {
		delimiter = string(impResult.Delimiter)
	}

	// DDL/DML changed; clear cached last result only.
	lastResult = nil
	lastResultPager.reset()

	return map[string]interface{}{
		"success":      true,
		"tableName":    tableName,
		"rowsImported": int(impResult.RowsInserted),
		"rowsSkipped":  int(impResult.RowsSkipped),
		"columns":      stringsToInterfaces(columns),
		"warnings":     stringsToInterfaces(warnings),
		"delimiter":    delimiter,
		"hadHeader":    impResult.HadHeader,
	}
}

// executeQuery executes a single SQL query and returns results.
func executeQuery(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("query", func() interface{} { return executeQueryRequest(this, args) })
}

func executeQueryRequest(this js.Value, args []js.Value) interface{} {
	if len(args) < 1 {
		return jsErr("Usage: executeQuery(sqlQuery)")
	}

	queryStr, err := normalizeSQLInput(args[0].String())
	if err != nil {
		return jsErr(err.Error())
	}

	start := time.Now()
	result, err := executeSQLText(queryStr)
	if err != nil {
		return jsErr(err.Error())
	}
	lastQueryDurMs = float64(time.Since(start).Microseconds()) / 1000.0
	lastResult = result

	return successResultPayload(result, 0)
}

// executeMulti runs multiple semicolon-separated SQL statements and returns
// the result of the last SELECT (or an aggregate summary).
func executeMulti(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("query", func() interface{} { return executeMultiRequest(this, args) })
}

func executeMultiRequest(this js.Value, args []js.Value) interface{} {
	if len(args) < 1 {
		return jsErr("Usage: executeMulti(sql)")
	}

	raw := args[0].String()
	if len(raw) > maxSQLBytes {
		return jsErr(fmt.Sprintf("SQL exceeds max size (%d bytes)", maxSQLBytes))
	}

	stmts := splitStatements(raw)
	if len(stmts) == 0 {
		return jsErr("No SQL statements found")
	}
	if len(stmts) > maxMultiStatements {
		return jsErr(fmt.Sprintf("SQL batch exceeds statement limit (%d)", maxMultiStatements))
	}

	start := time.Now()
	batchCtx, cancelBatch := context.WithTimeout(context.Background(), defaultMultiTimeout)
	defer cancelBatch()
	// Do not leave a previous query exportable when this batch fails part-way
	// through. Earlier statements may still have mutated the local database.
	lastResult = nil
	lastResultPager.reset()
	var lastRS *tinysql.ResultSet
	for i, stmtRaw := range stmts {
		stmtSQL, err := normalizeSQLInput(stmtRaw)
		if err != nil {
			return jsErr(fmt.Sprintf("Statement %d: %v", i+1, err))
		}
		statementCtx, cancelStatement := context.WithTimeout(batchCtx, defaultQueryTimeout)
		rs, err := executeSQLTextWithContext(statementCtx, stmtSQL)
		cancelStatement()
		if err != nil {
			if errors.Is(batchCtx.Err(), context.DeadlineExceeded) {
				return jsErr(fmt.Sprintf("Batch query timeout after %s", defaultMultiTimeout))
			}
			if errors.Is(err, context.DeadlineExceeded) {
				return jsErr(fmt.Sprintf("Statement %d timeout after %s", i+1, defaultQueryTimeout))
			}
			return jsErr(fmt.Sprintf("Statement %d: %v", i+1, err))
		}
		if rs != nil {
			lastRS = rs
		}
	}

	lastQueryDurMs = float64(time.Since(start).Microseconds()) / 1000.0
	limitedResult, limitInfo, err := limitResultForBrowser(lastRS)
	if err != nil {
		return jsErr("Result preview failed: " + err.Error())
	}
	lastResult = limitedResult
	payload := successResultPayload(limitedResult, len(stmts))
	applyResultLimitPayload(payload, limitInfo)
	return payload
}

// clearDatabase clears all tables from the database.
func clearDatabase(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("database", func() interface{} { return clearDatabaseRequest(this, args) })
}

func clearDatabaseRequest(this js.Value, args []js.Value) interface{} {
	tinysql.StopJobScheduler(db)
	db = tinysql.NewDB()
	queryCache = tinysql.NewQueryCache(queryCacheSize)
	startJobScheduler()
	lastResult = nil
	lastResultPager.reset()
	return map[string]interface{}{
		"success": true,
		"message": "Database cleared",
	}
}

// exportDatabase serializes the current database as a base64 GOB snapshot.
// It remains available for backwards-compatible URLs and older browser
// clients. The workspace UI uses exportDatabaseBytes to avoid Base64 overhead.
func exportDatabase(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("snapshot", func() interface{} { return exportDatabaseRequest(this, args) })
}

func exportDatabaseRequest(this js.Value, args []js.Value) interface{} {
	data, err := tinysql.SaveToBytes(db)
	if err != nil {
		return jsErr("export failed: " + err.Error())
	}
	return map[string]interface{}{
		"success":    true,
		"data":       base64.StdEncoding.EncodeToString(data),
		"sizeBytes":  len(data),
		"exportedAt": time.Now().UTC().Format(time.RFC3339),
	}
}

// exportDatabaseBytes serializes the current database to a Uint8Array. The
// worker transfers that ArrayBuffer to the UI, avoiding the 33% Base64 size
// expansion and one full text conversion on every autosave.
func exportDatabaseBytes(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("snapshot", func() interface{} { return exportDatabaseBytesRequest(this, args) })
}

func exportDatabaseBytesRequest(this js.Value, args []js.Value) interface{} {
	data, err := tinysql.SaveToBytes(db)
	if err != nil {
		return jsErr("export failed: " + err.Error())
	}
	return map[string]interface{}{
		"success":    true,
		"data":       bytesToJSUint8Array(data),
		"sizeBytes":  len(data),
		"format":     "tinysql-gob",
		"exportedAt": time.Now().UTC().Format(time.RFC3339),
	}
}

// importDatabase replaces the current database from a base64 GOB snapshot.
func importDatabase(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("snapshot", func() interface{} { return importDatabaseRequest(this, args) })
}

func importDatabaseRequest(this js.Value, args []js.Value) interface{} {
	if len(args) < 1 {
		return jsErr("Usage: importDatabase(snapshot)")
	}
	encoded := strings.TrimSpace(args[0].String())
	if encoded == "" {
		return jsErr("snapshot must not be empty")
	}
	if len(encoded) > base64.StdEncoding.EncodedLen(maxSnapshotBytes) {
		return jsErr(fmt.Sprintf("snapshot exceeds max size (%d bytes)", maxSnapshotBytes))
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return jsErr("invalid base64 snapshot: " + err.Error())
	}
	if len(data) > maxSnapshotBytes {
		return jsErr(fmt.Sprintf("snapshot exceeds max size (%d bytes)", maxSnapshotBytes))
	}
	loaded, err := tinysql.LoadFromBytes(data)
	if err != nil {
		return jsErr("import failed: " + err.Error())
	}
	tinysql.StopJobScheduler(db)
	db = loaded
	queryCache = tinysql.NewQueryCache(queryCacheSize)
	startJobScheduler()
	lastResult = nil
	lastResultPager.reset()
	return map[string]interface{}{
		"success":   true,
		"message":   "Database imported",
		"sizeBytes": len(data),
	}
}

// importDatabaseBytes restores a database from a Uint8Array (or ArrayBuffer).
// It is the binary counterpart of importDatabase and is used by the modern
// workspace layer. Keeping the text variant above means older share/demo code
// keeps working unchanged.
func importDatabaseBytes(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("snapshot", func() interface{} { return importDatabaseBytesRequest(this, args) })
}

func importDatabaseBytesRequest(this js.Value, args []js.Value) interface{} {
	if len(args) < 1 {
		return jsErr("Usage: importDatabaseBytes(snapshot)")
	}
	data, err := jsSnapshotBytes(args[0])
	if err != nil {
		return jsErr(err.Error())
	}
	loaded, err := tinysql.LoadFromBytes(data)
	if err != nil {
		return jsErr("import failed: " + err.Error())
	}
	tinysql.StopJobScheduler(db)
	db = loaded
	queryCache = tinysql.NewQueryCache(queryCacheSize)
	startJobScheduler()
	lastResult = nil
	lastResultPager.reset()
	return map[string]interface{}{
		"success":   true,
		"message":   "Database imported",
		"sizeBytes": len(data),
	}
}

// validateDatabaseBytes checks that a binary snapshot can be loaded without
// replacing the live database. Workspace recovery uses this before selecting
// a generation, so a corrupt candidate cannot mutate the currently open
// workspace simply because it was being probed.
func validateDatabaseBytes(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("snapshot-validation", func() interface{} {
		if len(args) < 1 {
			return jsErr("Usage: validateDatabaseBytes(snapshot)")
		}
		data, err := jsSnapshotBytes(args[0])
		if err != nil {
			return jsErr(err.Error())
		}
		loaded, err := tinysql.LoadFromBytes(data)
		if err != nil {
			return jsErr("snapshot validation failed: " + err.Error())
		}
		_ = loaded.Close()
		return map[string]interface{}{
			"success":   true,
			"message":   "Database snapshot is valid",
			"sizeBytes": len(data),
		}
	})
}

func bytesToJSUint8Array(data []byte) js.Value {
	output := js.Global().Get("Uint8Array").New(len(data))
	js.CopyBytesToJS(output, data)
	return output
}

func jsSnapshotBytes(input js.Value) ([]byte, error) {
	if input.IsUndefined() || input.IsNull() {
		return nil, fmt.Errorf("snapshot must not be empty")
	}

	uint8Array := js.Global().Get("Uint8Array")
	arrayBuffer := js.Global().Get("ArrayBuffer")
	if !uint8Array.Truthy() {
		return nil, fmt.Errorf("this runtime cannot read binary snapshots")
	}
	value := input
	if arrayBuffer.Truthy() && input.InstanceOf(arrayBuffer) {
		value = uint8Array.New(input)
	}
	if !value.InstanceOf(uint8Array) {
		return nil, fmt.Errorf("snapshot must be an ArrayBuffer or Uint8Array")
	}
	length := value.Length()
	if length == 0 {
		return nil, fmt.Errorf("snapshot must not be empty")
	}
	if length > maxSnapshotBytes {
		return nil, fmt.Errorf("snapshot exceeds max size (%d bytes)", maxSnapshotBytes)
	}
	data := make([]byte, length)
	if copied := js.CopyBytesToGo(data, value); copied != length {
		return nil, fmt.Errorf("could not read binary snapshot")
	}
	return data, nil
}

// dropTable removes a user table from the database.
func dropTable(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("database", func() interface{} { return dropTableRequest(this, args) })
}

func dropTableRequest(this js.Value, args []js.Value) interface{} {
	if len(args) < 1 {
		return jsErr("Usage: dropTable(tableName)")
	}
	name := strings.TrimSpace(args[0].String())
	if name == "" {
		return jsErr("table name must not be empty")
	}
	lower := strings.ToLower(name)
	if strings.HasPrefix(lower, "sys.") || strings.HasPrefix(lower, "catalog.") {
		return jsErr("virtual tables cannot be dropped")
	}
	if err := db.Drop(tenant, name); err != nil {
		return jsErr("drop failed: " + err.Error())
	}
	lastResult = nil
	lastResultPager.reset()
	return map[string]interface{}{
		"success": true,
		"message": "Table dropped",
		"table":   name,
	}
}

// listTables returns the names and row counts of all loaded tables,
// plus virtual sys.* and catalog.* tables.
func listTables(this js.Value, args []js.Value) interface{} {
	tables := db.ListTables(tenant)
	sort.Slice(tables, func(i, j int) bool {
		return strings.ToLower(tables[i].Name) < strings.ToLower(tables[j].Name)
	})

	out := make([]interface{}, 0, len(tables)+20)
	for _, tbl := range tables {
		cols := make([]interface{}, len(tbl.Cols))
		for i, c := range tbl.Cols {
			cols[i] = map[string]interface{}{
				"name": c.Name,
				"type": c.Type.String(),
			}
		}
		out = append(out, map[string]interface{}{
			"name":    tbl.Name,
			"rows":    len(tbl.Rows),
			"columns": cols,
			"kind":    "table",
		})
	}

	sysNames := []string{"tables", "columns", "constraints", "indexes", "views", "functions", "variables", "status", "memory", "storage", "config", "connections", "objects", "dependencies", "statistics"}
	for _, n := range sysNames {
		out = append(out, map[string]interface{}{
			"name":    "sys." + n,
			"rows":    -1,
			"columns": []interface{}{},
			"kind":    "virtual",
		})
	}

	catNames := []string{"tables", "columns", "functions", "jobs", "views"}
	for _, n := range catNames {
		out = append(out, map[string]interface{}{
			"name":    "catalog." + n,
			"rows":    -1,
			"columns": []interface{}{},
			"kind":    "virtual",
		})
	}

	return map[string]interface{}{"success": true, "tables": out}
}

// getTableSchema returns column names, types and row count for a table.
func getTableSchema(this js.Value, args []js.Value) interface{} {
	if len(args) < 1 {
		return jsErr("Usage: getTableSchema(tableName)")
	}
	name := strings.TrimSpace(args[0].String())
	if name == "" {
		return jsErr("table name must not be empty")
	}

	lower := strings.ToLower(name)
	if strings.HasPrefix(lower, "sys.") || strings.HasPrefix(lower, "catalog.") {
		q := fmt.Sprintf("SELECT * FROM %s LIMIT 1", name)
		rs, err := executeSQLText(q)
		if err != nil {
			return jsErr(err.Error())
		}
		if rs == nil {
			rs = &tinysql.ResultSet{}
		}
		cols := make([]interface{}, len(rs.Cols))
		for i, c := range rs.Cols {
			cols[i] = map[string]interface{}{"name": c, "type": "DYNAMIC"}
		}
		return map[string]interface{}{
			"success": true,
			"name":    name,
			"rows":    len(rs.Rows),
			"virtual": true,
			"columns": cols,
		}
	}

	tbl, err := db.Get(tenant, name)
	if err != nil {
		return jsErr("Table not found: " + name)
	}
	cols := make([]interface{}, len(tbl.Cols))
	for i, c := range tbl.Cols {
		cols[i] = map[string]interface{}{"name": c.Name, "type": c.Type.String()}
	}
	return map[string]interface{}{
		"success": true,
		"name":    name,
		"rows":    len(tbl.Rows),
		"columns": cols,
	}
}

// exportResults exports the last query result in the requested format.
// format: csv, json, xml
func exportResults(this js.Value, args []js.Value) interface{} {
	return trackRuntimeRequest("export", func() interface{} { return exportResultsRequest(this, args) })
}

func exportResultsRequest(this js.Value, args []js.Value) interface{} {
	if len(args) < 1 {
		return jsErr("Usage: exportResults(format)")
	}
	format := strings.ToLower(strings.TrimSpace(args[0].String()))
	if lastResult == nil || len(lastResult.Rows) == 0 {
		return jsErr("No results to export")
	}

	var buf strings.Builder
	var mimeType, ext string

	switch format {
	case "csv":
		mimeType, ext = "text/csv", "csv"
		w := csv.NewWriter(&buf)
		keys := resultColumnKeys(lastResult.Cols)
		rec := make([]string, len(keys))
		_ = w.Write(lastResult.Cols)
		for _, row := range lastResult.Rows {
			for i, key := range keys {
				rec[i] = resultCellText(row[key])
			}
			_ = w.Write(rec)
		}
		w.Flush()
		if err := w.Error(); err != nil {
			return jsErr("CSV export failed: " + err.Error())
		}
	case "json":
		mimeType, ext = "application/json", "json"
		// Browser downloads have always used encoding/json's base64 strings for BLOBs.
		opts := exporter.Options{PrettyJSON: true, JSONBinaryMode: "legacy-string"}
		if err := exporter.ExportJSON(&buf, lastResult, opts); err != nil {
			return jsErr("JSON export failed: " + err.Error())
		}
	case "xml":
		mimeType, ext = "application/xml", "xml"
		keys := resultColumnKeys(lastResult.Cols)
		type field struct{ start, end string }
		tags := make([]field, len(keys))
		for i, column := range lastResult.Cols {
			tag := xmlTagName(column)
			tags[i] = field{"    <" + tag + ">", "</" + tag + ">\n"}
		}
		buf.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<rows>\n")
		for _, row := range lastResult.Rows {
			buf.WriteString("  <row>\n")
			for i, key := range keys {
				buf.WriteString(tags[i].start)
				xml.EscapeText(&buf, []byte(resultCellText(row[key])))
				buf.WriteString(tags[i].end)
			}
			buf.WriteString("  </row>\n")
		}
		buf.WriteString("</rows>\n")
	case "tsv":
		mimeType, ext = "text/tab-separated-values", "tsv"
		if err := exporter.ExportTSV(&buf, lastResult, exporter.Options{}); err != nil {
			return jsErr("TSV export failed: " + err.Error())
		}
	case "ndjson":
		mimeType, ext = "application/x-ndjson", "ndjson"
		if err := exporter.ExportNDJSON(&buf, lastResult, exporter.Options{}); err != nil {
			return jsErr("NDJSON export failed: " + err.Error())
		}
	case "sql":
		mimeType, ext = "application/sql", "sql"
		if err := exporter.ExportSQL(&buf, lastResult, "query_results"); err != nil {
			return jsErr("SQL export failed: " + err.Error())
		}
	case "geojson":
		mimeType, ext = "application/geo+json", "geojson"
		if err := exporter.ExportGeoJSON(&buf, lastResult, "", exporter.Options{}); err != nil {
			return jsErr("GeoJSON export failed: " + err.Error() + " (does the result include a GEOMETRY column?)")
		}
	case "topojson":
		mimeType, ext = "application/json", "topojson"
		if err := exporter.ExportTopoJSON(&buf, lastResult, "", "", exporter.Options{}); err != nil {
			return jsErr("TopoJSON export failed: " + err.Error() + " (does the result include a GEOMETRY column?)")
		}
	default:
		return jsErr("Unknown format: " + format + ". Use csv, tsv, json, ndjson, sql, xml, geojson or topojson.")
	}

	return map[string]interface{}{
		"success":  true,
		"data":     buf.String(),
		"mimeType": mimeType,
		"ext":      ext,
	}
}

// stringsToInterfaces converts a []string to []interface{} for JS interop.
func stringsToInterfaces(ss []string) []interface{} {
	out := make([]interface{}, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

// parseSimpleXML converts row-based XML into []map[string]string so it can be
// fed through the JSON importer.
func parseSimpleXML(data string) ([]map[string]string, error) {
	decoder := xml.NewDecoder(strings.NewReader(data))
	var rows []map[string]string
	var currentRow map[string]string
	var currentKey string
	depth := 0

	for {
		tok, err := decoder.Token()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}

		switch t := tok.(type) {
		case xml.StartElement:
			depth++
			if depth == 2 {
				currentRow = make(map[string]string)
				for _, a := range t.Attr {
					currentRow[a.Name.Local] = a.Value
				}
			} else if depth == 3 {
				currentKey = t.Name.Local
			}
		case xml.CharData:
			if depth == 3 && currentKey != "" && currentRow != nil {
				value := strings.TrimSpace(string(t))
				if value != "" {
					currentRow[currentKey] = value
				}
			}
		case xml.EndElement:
			if depth == 3 {
				currentKey = ""
			}
			if depth == 2 && currentRow != nil {
				if len(currentRow) > 0 {
					rows = append(rows, currentRow)
				}
				currentRow = nil
			}
			depth--
		}
	}

	if len(rows) == 0 {
		return nil, fmt.Errorf("no row elements found in XML")
	}
	return rows, nil
}

func xmlTagName(col string) string {
	col = strings.TrimSpace(col)
	if col == "" {
		return "col"
	}
	var b strings.Builder
	for i, r := range col {
		valid := unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == '.'
		if i == 0 && !(unicode.IsLetter(r) || r == '_') {
			b.WriteString("c_")
		}
		if valid {
			b.WriteRune(r)
		} else {
			b.WriteRune('_')
		}
	}
	if b.Len() == 0 {
		return "col"
	}
	return b.String()
}
