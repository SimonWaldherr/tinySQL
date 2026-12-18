package importer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ============================================================================
// File Format Detection and Import
// ============================================================================

// ImportFile detects the file format and imports it into a tinySQL table.
// Supports: CSV, TSV, JSON, BSON, XML and common map data formats
// (GeoJSON, KML, Shapefile, OSM XML, GeoPackage, MBTiles, routing graph
// JSON/CSV/NDJSON).
//
// Parameters:
//   - ctx: Context for cancellation
//   - db: Target database instance
//   - tenant: Tenant/schema name (use "default" for single-tenant mode)
//   - tableName: Target table name (if empty, derived from filename)
//   - filePath: Path to the file to import
//   - opts: Optional configuration (nil uses sensible defaults)
//
// Returns ImportResult with metadata and any error encountered.
func ImportFile(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	filePath string,
	opts *ImportOptions,
) (*ImportResult, error) {
	lowerPath := strings.ToLower(filePath)
	ext := filepath.Ext(lowerPath)

	// If table name not provided, derive from filename
	if tableName == "" {
		base := filepath.Base(filePath)
		tableName = strings.TrimSuffix(base, filepath.Ext(base))
		tableName = sanitizeTableName(tableName)
	}

	// CSV and TSV readers recognize gzip by its header. Dispatch them using
	// the inner extension even when the file name uses uppercase suffixes.
	if ext == ".gz" {
		lowerPath = strings.TrimSuffix(lowerPath, ".gz")
		ext = filepath.Ext(lowerPath)
	}
	isRoutingGraphJSON := strings.HasSuffix(lowerPath, ".graph.json") ||
		strings.HasSuffix(lowerPath, ".routinggraph.json") ||
		strings.HasSuffix(lowerPath, ".routing-graph.json") ||
		strings.HasSuffix(lowerPath, ".routing_graph.json")

	switch ext {
	case ".shp":
		// Shapefiles are multi-file sets; pass the path for the reader to open.
		return ImportShapefile(ctx, db, tenant, tableName, filePath, opts)
	case ".mbtiles":
		// MBTiles is a SQLite database; the importer needs random access to the
		// file path rather than a stream.
		return ImportMBTiles(ctx, db, tenant, tableName, filePath, opts)
	case ".gpkg", ".gpkx", ".geopackage":
		// GeoPackage is a standard SQLite container and needs random access.
		return ImportGeoPackage(ctx, db, tenant, tableName, filePath, opts)
	case ".pbf":
		return nil, fmt.Errorf("OSM PBF import is not supported yet; convert %s to .osm XML first", filepath.Base(filePath))
	}

	// Open stream-based formats after path-only formats have been handled.
	f, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("open file: %w", err)
	}
	defer func() { _ = f.Close() }()

	// Import based on format
	switch ext {
	case ".geojson":
		return ImportGeoJSON(ctx, db, tenant, tableName, f, opts)

	case ".topojson":
		return ImportTopoJSON(ctx, db, tenant, tableName, f, opts)

	case ".kml":
		return ImportKML(ctx, db, tenant, tableName, f, opts)

	case ".osm":
		return ImportOSM(ctx, db, tenant, tableName, f, opts)

	case ".rg", ".routinggraph", ".routing-graph", ".routing_graph":
		return ImportRoutingGraph(ctx, db, tenant, tableName, f, opts)

	case ".zip":
		return ImportShapefileZip(ctx, db, tenant, tableName, f, opts)

	case ".csv":
		if opts == nil {
			opts = &ImportOptions{}
		}
		if len(opts.DelimiterCandidates) == 0 {
			opts.DelimiterCandidates = []rune{','}
		}
		return ImportCSV(ctx, db, tenant, tableName, f, opts)

	case ".tsv", ".tab":
		if opts == nil {
			opts = &ImportOptions{}
		}
		opts.DelimiterCandidates = []rune{'\t'}
		return ImportCSV(ctx, db, tenant, tableName, f, opts)

	case ".xlsx":
		return importXLSXFile(ctx, db, tenant, tableName, f, opts)

	case ".bson":
		return ImportBSON(ctx, db, tenant, tableName, f, opts)
	case ".json":
		if isRoutingGraphJSON {
			return ImportRoutingGraph(ctx, db, tenant, tableName, f, opts)
		}
		return ImportJSON(ctx, db, tenant, tableName, f, opts)

	case ".ndjson", ".jsonl":
		return ImportJSON(ctx, db, tenant, tableName, f, opts)

	case ".yaml", ".yml":
		if opts == nil {
			opts = &ImportOptions{}
		}
		// Simple YAML import: convert to records and reuse JSON path
		return ImportYAML(ctx, db, tenant, tableName, f, opts)

	case ".xml":
		if strings.HasSuffix(lowerPath, ".osm.xml") {
			return ImportOSM(ctx, db, tenant, tableName, f, opts)
		}
		return ImportXML(ctx, db, tenant, tableName, f, opts)

	default:
		// Try auto-detection by content
		return importByContent(ctx, db, tenant, tableName, f, opts)
	}
}

// importByContent attempts to detect format by examining file content.
func importByContent(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	src io.Reader,
	opts *ImportOptions,
) (*ImportResult, error) {
	// Pass the buffered reader on so the parser consumes the probe bytes
	// without seeking and reading them again.
	br := bufio.NewReader(src)
	peek, _ := br.Peek(512)
	if text := bytes.TrimSpace(peek); len(text) > 0 {
		switch text[0] {
		case '{', '[':
			return ImportJSON(ctx, db, tenant, tableName, br, opts)
		case '<':
			return ImportXML(ctx, db, tenant, tableName, br, opts)
		}
	}
	return ImportCSV(ctx, db, tenant, tableName, br, opts)
}

// ImportYAML provides basic YAML -> table import. It supports a YAML list
// of mappings or a single mapping. This is a convenience helper and does
// not attempt to support every YAML feature; it converts YAML to Go maps
// and processes them similarly to JSON imports.
func ImportYAML(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	src io.Reader,
	opts *ImportOptions,
) (*ImportResult, error) {
	if opts == nil {
		opts = &ImportOptions{}
	}
	applyDefaults(opts)
	src = limitInput(ctx, src, opts)

	all, err := io.ReadAll(src)
	if err != nil {
		return nil, fmt.Errorf("read YAML: %w", err)
	}

	records, err := decodeYAMLRecords(all)
	if err != nil {
		return nil, err
	}

	if len(records) == 0 {
		return nil, fmt.Errorf("no records found in YAML")
	}

	// Extract column names
	colNames := make([]string, 0, len(records[0]))
	for k := range records[0] {
		colNames = append(colNames, k)
	}
	sanitizeColumnNames(colNames)

	var sampleData [][]string
	if opts.TypeInference {
		sampleData = make([][]string, 0, len(records))
		for _, rec := range records {
			row := make([]string, len(colNames))
			for i, col := range colNames {
				if v := rec[col]; v != nil {
					row[i] = scalarImportText(v)
				}
			}
			sampleData = append(sampleData, row)
		}
	}

	colTypes := inferOrDefaultColumnTypes(sampleData, len(colNames), opts)

	result := &ImportResult{Encoding: "utf-8", Errors: make([]string, 0), ColumnNames: colNames, ColumnTypes: colTypes}

	if opts.CreateTable {
		if err := createTable(ctx, db, tenant, tableName, colNames, colTypes); err != nil {
			return nil, err
		}
	}
	if opts.Truncate {
		if err := truncateTable(ctx, db, tenant, tableName); err != nil {
			return nil, err
		}
	}

	tbl, err := db.Get(tenant, tableName)
	if err != nil {
		return nil, fmt.Errorf("get table: %w", err)
	}

	nulls := newNullMatcher(opts.NullLiterals)
	for i, rec := range records {
		row := make([]any, len(colNames))
		for j, col := range colNames {
			if val, ok := rec[col]; ok {
				var text string
				if sampleData != nil && val != nil {
					text = sampleData[i][j]
				} else {
					text = scalarImportText(val)
				}
				converted, err := convertValue(text, colTypes[j], opts.DateTimeFormats, nulls)
				if err != nil && opts.StrictTypes {
					result.Errors = append(result.Errors, fmt.Sprintf("row %d, col %s: %v", i+1, col, err))
					result.RowsSkipped++
					continue
				}
				row[j] = converted
			}
		}
		tbl.Rows = append(tbl.Rows, row)
		result.RowsInserted++
	}

	return result, nil
}

// sanitizeTableName converts a filename to a valid table name.
func sanitizeTableName(name string) string {
	// Replace non-alphanumeric chars with underscore
	name = strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '_' {
			return r
		}
		return '_'
	}, name)

	// Remove leading digits
	name = strings.TrimLeftFunc(name, func(r rune) bool {
		return r >= '0' && r <= '9'
	})

	if name == "" {
		name = "imported_table"
	}

	return name
}

// ============================================================================
// JSON Import
// ============================================================================

// A destination may be reused once the previous record has been consumed.
type documentReader func(dst map[string]any) (map[string]any, error)

// streamJSONRecords returns a pull-based decoder for JSON arrays, single
// objects and NDJSON. ImportJSON can therefore retain only its inference
// sample and current insert batch instead of materializing the whole input.
func streamJSONRecords(src io.Reader, result *ImportResult, maxRecordBytes int) (documentReader, error) {
	br := bufio.NewReader(src)
	// Peek only the first non-whitespace byte so a live stream can yield
	// its first record without waiting for a full buffer.
	var first byte
	for {
		b, err := br.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("read JSON input: %w", err)
		}
		if b != ' ' && b != '\r' && b != '\t' && b != '\n' {
			first = b
			if err := br.UnreadByte(); err != nil {
				return nil, err
			}
			break
		}
	}
	if first == '[' {
		dec := json.NewDecoder(br)
		dec.UseNumber()
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("read JSON array token: %w", err)
		}
		if delim, ok := tok.(json.Delim); !ok || delim != '[' {
			return nil, fmt.Errorf("expected JSON array")
		}
		closed := false
		return func(rec map[string]any) (map[string]any, error) {
			if closed {
				return nil, io.EOF
			}
			if !dec.More() {
				if _, err := dec.Token(); err != nil {
					return nil, fmt.Errorf("close JSON array: %w", err)
				}
				closed = true
				return nil, io.EOF
			}
			clear(rec)
			if err := dec.Decode(&rec); err != nil {
				return nil, fmt.Errorf("decode JSON record: %w", err)
			}
			return rec, nil
		}, nil
	}
	if first == '{' {
		scanner := bufio.NewScanner(br)
		if maxRecordBytes > 0 {
			scanner.Buffer(nil, maxRecordBytes)
		}
		return func(rec map[string]any) (map[string]any, error) {
			for scanner.Scan() {
				line := bytes.TrimSpace(scanner.Bytes())
				if len(line) == 0 {
					continue
				}
				clear(rec)
				if err := decodeJSONLine(line, &rec); err != nil {
					result.Errors = append(result.Errors, fmt.Sprintf("decode record: %v", err))
					continue
				}
				return rec, nil
			}
			if err := scanner.Err(); err != nil {
				return nil, fmt.Errorf("scan NDJSON: %w", err)
			}
			return nil, io.EOF
		}, nil
	}
	return nil, fmt.Errorf("unsupported JSON format")
}

// The ordinary unmarshal path avoids a decoder allocation per line. Only
// integers of 16 or more digits can exceed float64's exact integer range.
func decodeJSONLine(line []byte, rec *map[string]any) error {
	digits := 0
	for _, c := range line {
		if c < '0' || c > '9' {
			digits = 0
			continue
		}
		digits++
		if digits == 16 {
			dec := json.NewDecoder(bytes.NewReader(line))
			dec.UseNumber()
			if err := dec.Decode(rec); err != nil {
				return err
			}
			if int(dec.InputOffset()) != len(line) {
				return errors.New("trailing data after JSON object")
			}
			return nil
		}
	}
	return json.Unmarshal(line, rec)
}

// buildJSONSampleData converts JSON records to sample data for type inference
func buildJSONSampleData(records []map[string]any, colNames []string) [][]string {
	sampleData := make([][]string, 0, len(records))
	for _, rec := range records {
		row := make([]string, len(colNames))
		for i, col := range colNames {
			if val, ok := rec[col]; ok && val != nil {
				row[i] = jsonImportValue(val)
			}
		}
		sampleData = append(sampleData, row)
	}
	return sampleData
}

func jsonImportValue(val any) string {
	switch v := val.(type) {
	case float64:
		// Keep integral NDJSON values in decimal notation for INT inference.
		if v == float64(int64(v)) {
			return strconv.FormatInt(int64(v), 10)
		}

	case map[string]any, []any:
		body, err := json.Marshal(val)
		if err == nil {
			return string(body)
		}
	}
	return scalarImportText(val)
}

// scalarImportText preserves fmt's default representation for decoded values
// while keeping common JSON, YAML and XML scalars out of the formatter.
func scalarImportText(val any) string {
	switch v := val.(type) {
	case json.Number:
		return string(v)
	case string:
		return v
	case bool:
		return strconv.FormatBool(v)
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64)
	default:
		return fmt.Sprint(v)
	}
}

func jsonCompositeColumn(records []map[string]any, column string) bool {
	for _, record := range records {
		switch record[column].(type) {
		case map[string]any, []any:
			return true
		}
	}
	return false
}

// ImportJSON imports JSON records from src into tableName for tenant.
func ImportJSON(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	src io.Reader,
	opts *ImportOptions,
) (*ImportResult, error) {
	if opts == nil {
		opts = &ImportOptions{}
	}
	applyDefaults(opts)
	src = limitInput(ctx, src, opts)

	result := &ImportResult{
		Encoding: "utf-8",
		Errors:   make([]string, 0),
	}

	nextRecord, err := streamJSONRecords(src, result, opts.MaxRecordBytes)
	if err != nil {
		return nil, err
	}

	return importDocuments(ctx, db, tenant, tableName, opts, result, nextRecord, "JSON")
}

func importDocuments(ctx context.Context, db *storage.DB, tenant, tableName string, opts *ImportOptions, result *ImportResult, nextRecord documentReader, format string) (*ImportResult, error) {
	// Buffer only the bounded inference sample. These records are inserted
	// before pulling the rest of the stream.
	sampleRecords := make([]map[string]any, 0, opts.SampleRecords)
	for len(sampleRecords) < opts.SampleRecords {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rec, err := nextRecord(nil)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		sampleRecords = append(sampleRecords, rec)
	}
	if len(sampleRecords) == 0 {
		return nil, fmt.Errorf("no records found in %s", format)
	}

	// Use the full inference sample and a stable order for sparse documents.
	fields := make(map[string]struct{})
	for _, record := range sampleRecords {
		for key := range record {
			fields[key] = struct{}{}
		}
	}
	colNames := make([]string, 0, len(fields))
	for key := range fields {
		colNames = append(colNames, key)
	}
	slices.Sort(colNames)
	if len(colNames) == 0 {
		return nil, fmt.Errorf("no fields found in %s sample", format)
	}
	result.ColumnNames = colNames

	var sampleData [][]string
	var colTypes []storage.ColType
	if format == "BSON" {
		colTypes = bsonColumnTypes(sampleRecords, colNames)
	} else {
		if opts.TypeInference {
			sampleData = buildJSONSampleData(sampleRecords, colNames)
		}
		colTypes = inferOrDefaultColumnTypes(sampleData, len(colNames), opts)
		for i, col := range colNames {
			if jsonCompositeColumn(sampleRecords, col) {
				colTypes[i] = storage.JsonType
			}
		}
	}
	result.ColumnTypes = colTypes
	primaryKeyColumn := -1
	for i, col := range colNames {
		if strings.EqualFold(col, opts.PrimaryKey) {
			primaryKeyColumn = i
			break
		}
	}

	// Convert and insert in bounded batches. This shares the fast append path
	// used by the geodata importers and keeps paged-index destinations from
	// materializing the entire table in memory.
	batch := make([][]any, 0, opts.BatchSize)
	batchOpts := *opts
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := insertTypedRows(ctx, db, tenant, tableName, colNames, colTypes, batch, &batchOpts, result); err != nil {
			return err
		}
		batch = batch[:0]
		batchOpts.CreateTable = false
		batchOpts.Truncate = false
		return nil
	}
	recordNumber := 0
	nulls := newNullMatcher(opts.NullLiterals)
	convertAndQueue := func(rec map[string]any, sampleRow []string) error {
		recordNumber++
		if err := ctx.Err(); err != nil {
			return err
		}
		row := make([]any, len(colNames))
		valid := true
		for j, col := range colNames {
			if val, ok := rec[col]; ok && val != nil {
				var converted any
				var err error
				if format == "BSON" {
					converted, err = bsonCell(val, colTypes[j])
				} else {
					var text string
					if sampleRow == nil {
						text = jsonImportValue(val)
					} else {
						text = sampleRow[j]
					}
					converted, err = convertValue(text, colTypes[j], opts.DateTimeFormats, nulls)
				}
				if err != nil && (opts.StrictTypes || format == "BSON") {
					result.Errors = append(result.Errors,
						fmt.Sprintf("row %d, col %s: %v", recordNumber, col, err))
					result.RowsSkipped++
					valid = false
					break
				}
				// SQL integer literals are represented as int by the engine, while
				// the generic importer uses int64. Keep an imported integer primary
				// key in the engine's native representation so later SQL writes
				// compare it as the same key.
				if j == primaryKeyColumn && format != "BSON" {
					if n, ok := converted.(int64); ok && int64(int(n)) == n {
						converted = int(n)
					}
				}
				row[j] = converted
			}
		}
		if !valid {
			return nil
		}
		batch = append(batch, row)
		// XML historically validated the entire document before creating or
		// truncating a table. Stage converted rows until the closing root tag.
		if format != "XML" && len(batch) == opts.BatchSize {
			if err := flush(); err != nil {
				return err
			}
		}
		return nil
	}
	for i, rec := range sampleRecords {
		var sampleRow []string
		if sampleData != nil {
			sampleRow = sampleData[i]
		}
		if err := convertAndQueue(rec, sampleRow); err != nil {
			return nil, err
		}
	}
	reuse := sampleRecords[0]
	for {
		rec, err := nextRecord(reuse)
		reuse = rec
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if err := convertAndQueue(rec, nil); err != nil {
			return nil, err
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	// Preserve CreateTable/Truncate semantics even when strict conversion
	// rejected every record before the first batch was flushed.
	if batchOpts.CreateTable || batchOpts.Truncate {
		if err := insertTypedRows(ctx, db, tenant, tableName, colNames, colTypes, nil, &batchOpts, result); err != nil {
			return nil, err
		}
	}

	return result, nil
}

// ============================================================================
// XML Import
// ============================================================================

// XMLRecord represents a generic XML element for table import.
type XMLRecord struct {
	XMLName xml.Name
	Attrs   []xml.Attr  `xml:",any,attr"`
	Content string      `xml:",chardata"`
	Nodes   []XMLRecord `xml:",any"`
}

// ImportXML imports XML data from a reader into a tinySQL table.
// Supports simple row-based XML like:
//
//	<root>
//	  <record id="1" name="Alice" />
//	  <record id="2" name="Bob" />
//	</root>
//
// or:
//
//	<root>
//	  <record><id>1</id><name>Alice</name></record>
//	  <record><id>2</id><name>Bob</name></record>
//	</root>
func ImportXML(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	src io.Reader,
	opts *ImportOptions,
) (*ImportResult, error) {
	if opts == nil {
		opts = &ImportOptions{}
	}
	applyDefaults(opts)
	src = limitInput(ctx, src, opts)

	result := &ImportResult{
		Encoding: "utf-8",
		Errors:   make([]string, 0),
	}

	next, err := streamXMLRecords(src)
	if err != nil {
		return nil, err
	}
	return importDocuments(ctx, db, tenant, tableName, opts, result, next, "XML")
}

// Consume direct children one at a time. Attribute-only rows do not need a
// reflected XMLRecord tree. Keep the root as a fallback for single values.
func streamXMLRecords(src io.Reader) (documentReader, error) {
	dec := xml.NewDecoder(src)
	var root xml.StartElement
	for {
		token, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("decode XML root: %w", err)
		}
		if start, ok := token.(xml.StartElement); ok {
			root = start
			break
		}
	}
	var text strings.Builder
	var emptyNames []string
	found, done := false, false
	return func(dst map[string]any) (map[string]any, error) {
		if done {
			return nil, io.EOF
		}
		if dst == nil {
			dst = make(map[string]any)
		} else {
			clear(dst)
		}
		for {
			token, err := dec.Token()
			if err != nil {
				return nil, fmt.Errorf("decode XML: %w", err)
			}
			switch t := token.(type) {
			case xml.CharData:
				if !found && len(emptyNames) == 0 && len(root.Attr) == 0 {
					text.Write(t)
				}
			case xml.StartElement:
				if err := readXMLRow(dec, t, dst); err != nil {
					return nil, fmt.Errorf("decode XML row %s: %w", t.Name.Local, err)
				}
				if len(dst) > 0 {
					if !found {
						found = true
						emptyNames = nil
						text.Reset()
					}
					return dst, nil
				}
				if !found {
					emptyNames = append(emptyNames, t.Name.Local)
				}
			case xml.EndElement:
				done = true
				if found {
					return nil, io.EOF
				}
				for _, a := range root.Attr {
					dst[a.Name.Local] = a.Value
				}
				for _, name := range emptyNames {
					dst[uniqueXMLFieldName(dst, name)] = ""
				}
				if value := strings.TrimSpace(text.String()); value != "" && len(dst) == 0 {
					dst["value"] = value
				}
				if len(dst) == 0 {
					return nil, io.EOF
				}
				return dst, nil
			}
		}
	}, nil
}

func readXMLRow(dec *xml.Decoder, start xml.StartElement, dst map[string]any) error {
	for _, a := range start.Attr {
		dst[a.Name.Local] = a.Value
	}
	var text strings.Builder
	for {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		switch t := token.(type) {
		case xml.StartElement:
			var child XMLRecord
			if err := dec.DecodeElement(&child, &t); err != nil {
				return err
			}
			dst[uniqueXMLFieldName(dst, t.Name.Local)] = xmlElementValue(child)
		case xml.CharData:
			if len(dst) == 0 {
				text.Write(t)
			}
		case xml.EndElement:
			if value := strings.TrimSpace(text.String()); value != "" && len(dst) == 0 {
				dst["value"] = value
			}
			return nil
		}
	}
}

func xmlElementMap(node XMLRecord) map[string]any {
	record := make(map[string]any)
	for _, attr := range node.Attrs {
		record[attr.Name.Local] = attr.Value
	}
	for _, child := range node.Nodes {
		name := child.XMLName.Local
		if name == "" {
			continue
		}
		record[uniqueXMLFieldName(record, name)] = xmlElementValue(child)
	}
	if content := strings.TrimSpace(node.Content); content != "" && len(record) == 0 {
		record["value"] = content
	}
	return record
}

func xmlElementValue(node XMLRecord) any {
	if len(node.Attrs) == 0 && len(node.Nodes) == 0 {
		return strings.TrimSpace(node.Content)
	}

	record := xmlElementMap(node)
	if len(record) == 1 {
		if value, ok := record["value"]; ok {
			return value
		}
	}

	data, err := json.Marshal(record)
	if err != nil {
		return fmt.Sprintf("%v", record)
	}
	return string(data)
}

func uniqueXMLFieldName(record map[string]any, base string) string {
	if _, ok := record[base]; !ok {
		return base
	}
	for i := 2; ; i++ {
		name := fmt.Sprintf("%s_%d", base, i)
		if _, ok := record[name]; !ok {
			return name
		}
	}
}

// ============================================================================
// OpenFile - Convenience function to open and query files directly
// ============================================================================

// OpenFile loads a file supported by ImportFile into a new in-memory database.
// The table name is derived from the filename unless specified in options.
//
// This is a convenience function for quick data exploration:
//
//	db, _ := importer.OpenFile(context.Background(), "data.csv", nil)
//	// Now you can query it with tinySQL
func OpenFile(ctx context.Context, filePath string, opts *ImportOptions) (*storage.DB, string, error) {
	db := storage.NewDB()
	tenant := "default"

	// Derive table name from file if not specified
	tableName := ""
	if opts != nil && opts.TableName != "" {
		tableName = opts.TableName
	} else {
		base := filepath.Base(filePath)
		tableName = strings.TrimSuffix(base, filepath.Ext(base))
		tableName = sanitizeTableName(tableName)
	}

	_, err := ImportFile(ctx, db, tenant, tableName, filePath, opts)
	if err != nil {
		return nil, "", err
	}

	return db, tableName, nil
}
