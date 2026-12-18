package exporter

import (
	"bufio"
	"crypto/sha256"
	"encoding/base64"
	"encoding/csv"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
	"github.com/SimonWaldherr/tinySQL/internal/engine"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func init() {
	// Register common concrete types stored in engine.Row (used as interface{}).
	gob.Register(time.Time{})
	gob.Register(json.RawMessage{})
}

// Options controls exporter behavior.
type Options struct {
	PrettyJSON   bool
	CSVNoHeader  bool
	CSVDelimiter rune
	// BinaryEncoding controls CSV rendering of BLOB values. "base64" is the
	// default and writes a self-identifying base64: payload; "hex" writes a
	// self-identifying hex: payload. SQL always uses SQLite-compatible X'..'.
	BinaryEncoding string
	// JSONBinaryEnvelope preserves the BLOB/text distinction in JSON by
	// encoding BLOBs as {"$tinysql":"blob","base64":"..."}. It is enabled
	// by default; set JSONBinaryMode to "legacy-string" for a plain base64
	// string compatible with encoding/json's historical []byte behaviour.
	JSONBinaryMode string
}

// TableManifest is a portable, versioned description of an exported table.
// DataSHA256 fingerprints the ordered rows and typed cells without exposing
// their contents. It allows an import/export workflow to verify parity before
// publishing an artifact.
type TableManifest struct {
	FormatVersion int              `json:"format_version"`
	Tenant        string           `json:"tenant"`
	Table         string           `json:"table"`
	TextEncoding  string           `json:"text_encoding"`
	RowCount      int              `json:"row_count"`
	DataSHA256    string           `json:"data_sha256"`
	Columns       []ManifestColumn `json:"columns"`
}

// ManifestColumn preserves portable schema information without exposing
// tinySQL internal implementation fields.
type ManifestColumn struct {
	Name         string `json:"name"`
	DeclaredType string `json:"declared_type"`
	Affinity     string `json:"affinity,omitempty"`
	NotNull      bool   `json:"not_null"`
	HasDefault   bool   `json:"has_default"`
	DefaultSQL   string `json:"default_sql,omitempty"`
	Constraint   string `json:"constraint,omitempty"`
}

// ExportTableManifest writes a deterministic JSON schema and data fingerprint
// for one table. The corresponding data can be exported as CSV, JSON or SQL.
func ExportTableManifest(w io.Writer, db *storage.DB, tenant, tableName string) error {
	table, err := db.Get(tenant, tableName)
	if err != nil {
		return err
	}
	manifest := TableManifest{
		FormatVersion: 1,
		Tenant:        tenant,
		Table:         table.Name,
		TextEncoding:  "utf-8",
		RowCount:      len(table.Rows),
		DataSHA256:    tableDataSHA256(table.Rows),
		Columns:       make([]ManifestColumn, len(table.Cols)),
	}
	for i, col := range table.Cols {
		declared := col.DeclaredType
		if declared == "" {
			declared = col.Type.String()
		}
		manifest.Columns[i] = ManifestColumn{
			Name:         col.Name,
			DeclaredType: declared,
			Affinity:     col.Affinity.String(),
			NotNull:      col.NotNull || col.Constraint == storage.PrimaryKey,
			HasDefault:   col.HasDefault,
			DefaultSQL:   manifestDefaultSQL(col),
			Constraint:   col.Constraint.String(),
		}
	}
	return json.NewEncoder(w).Encode(manifest)
}

func manifestDefaultSQL(col storage.Column) string {
	if !col.HasDefault {
		return ""
	}
	return string(appendSQLLiteral(nil, col.DefaultValue))
}

func tableDataSHA256(rows [][]any) string {
	h := sha256.New()
	// Batch small cells and bound temporary storage for large ones. The
	// destination is a hash.Hash, whose Write always succeeds.
	out := bufio.NewWriter(h)
	for _, row := range rows {
		for _, cell := range row {
			writeManifestCell(out, cell)
		}
		out.WriteByte(0xff)
	}
	out.Flush()
	return hex.EncodeToString(h.Sum(nil))
}

// Preserve the version 1 byte stream: type, decimal length, payload and NUL.
func writeManifestCell(out *bufio.Writer, v any) {
	var scratch [64]byte
	var kind, text string
	var value []byte
	var blob []byte
	switch x := v.(type) {
	case nil:
		kind = "null"
	case []byte:
		kind, blob = "blob", x
	case string:
		kind, text = "string", x
	case time.Time:
		kind, value = "time", x.UTC().AppendFormat(scratch[:0], time.RFC3339Nano)
	case int:
		kind, value = "int", strconv.AppendInt(scratch[:0], int64(x), 10)
	case int64:
		kind, value = "int64", strconv.AppendInt(scratch[:0], x, 10)
	case float64:
		kind, value = "float64", strconv.AppendFloat(scratch[:0], x, 'g', -1, 64)
	case bool:
		kind, value = "bool", strconv.AppendBool(scratch[:0], x)
	default:
		kind, text = fmt.Sprintf("%T", v), fmt.Sprint(v)
	}
	size := len(text) + len(value) + base64.StdEncoding.EncodedLen(len(blob))
	// Leave room for the header, any formatted scalar and its terminator.
	if out.Available() < 128 {
		out.Flush()
	}
	buf := append(out.AvailableBuffer(), kind...)
	buf = strconv.AppendInt(append(buf, ':'), int64(size), 10)
	buf = append(buf, ':')
	if size < cap(buf)-len(buf) {
		buf = append(buf, text...)
		buf = append(buf, value...)
		if len(blob) > 0 {
			buf = base64.StdEncoding.AppendEncode(buf, blob)
		}
		out.Write(append(buf, 0))
		return
	}
	out.Write(buf)
	out.WriteString(text)
	for len(blob) > 0 {
		// Encode complete triples except at the end of the cell.
		if out.Available() < 4 {
			out.Flush()
		}
		n := min(len(blob), out.Available()/4*3)
		out.Write(base64.StdEncoding.AppendEncode(out.AvailableBuffer(), blob[:n]))
		blob = blob[n:]
	}
	out.WriteByte(0)
}

func valueToString(v any, binaryEncoding string) string {
	if v == nil {
		return ""
	}
	switch t := v.(type) {
	case bson.Value:
		return valueToString(t.SQLValue(), binaryEncoding)
	case json.RawMessage:
		return string(t)
	case string:
		return t
	case bool:
		return strconv.FormatBool(t)
	case int:
		return strconv.FormatInt(int64(t), 10)
	case int8:
		return strconv.FormatInt(int64(t), 10)
	case int16:
		return strconv.FormatInt(int64(t), 10)
	case int32:
		return strconv.FormatInt(int64(t), 10)
	case int64:
		return strconv.FormatInt(t, 10)
	case uint:
		return strconv.FormatUint(uint64(t), 10)
	case uint8:
		return strconv.FormatUint(uint64(t), 10)
	case uint16:
		return strconv.FormatUint(uint64(t), 10)
	case uint32:
		return strconv.FormatUint(uint64(t), 10)
	case uint64:
		return strconv.FormatUint(t, 10)
	case float32:
		return strconv.FormatFloat(float64(t), 'f', -1, 32)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case time.Time:
		return t.Format(time.RFC3339)
	case []byte:
		return blobToString(t, strings.EqualFold(binaryEncoding, "hex"))
	default:
		return fmt.Sprint(t)
	}
}

func blobToString(blob []byte, asHex bool) string {
	var text strings.Builder
	var scratch [512]byte
	if asHex {
		text.Grow(len("hex:") + hex.EncodedLen(len(blob)))
	} else {
		text.Grow(len("base64:") + base64.StdEncoding.EncodedLen(len(blob)))
	}
	_ = writeBlob(&text, blob, scratch[:0], asHex)
	return text.String()
}

// ExportCSV writes ResultSet rows as CSV to w. Column order is preserved.
func ExportCSV(w io.Writer, rs *engine.ResultSet, opts Options) error {
	out := bufio.NewWriter(w)
	csvw := csv.NewWriter(out)
	if opts.CSVDelimiter != 0 {
		csvw.Comma = opts.CSVDelimiter
	}
	if !opts.CSVNoHeader {
		if err := csvw.Write(rs.Cols); err != nil {
			return err
		}
	}
	keys := resultColumnKeys(rs.Cols)
	switch csvw.Comma {
	case ',', '\t', ';', '|':
		// These delimiters cannot occur in numbers, RFC3339 timestamps,
		// or either binary representation.
		fields := textFields{delimiter: byte(csvw.Comma), hex: strings.EqualFold(opts.BinaryEncoding, "hex")}
		for _, r := range rs.Rows {
			for i, key := range keys {
				if i > 0 {
					if err := out.WriteByte(fields.delimiter); err != nil {
						return err
					}
				}
				if err := fields.write(out, r[key]); err != nil {
					return err
				}
			}
			if err := out.WriteByte('\n'); err != nil {
				return err
			}
		}
	default:
		row := make([]string, len(keys))
		for _, r := range rs.Rows {
			for i, key := range keys {
				row[i] = valueToString(r[key], opts.BinaryEncoding)
			}
			if err := csvw.Write(row); err != nil {
				return err
			}
		}
	}
	csvw.Flush()
	return csvw.Error()
}

// jsonRowMap converts one ResultSet row into a map keyed by display column
// name, applying jsonValue's BLOB envelope handling per Options.
func jsonRowMap(r engine.Row, cols []string, opts Options) map[string]any {
	m := make(map[string]any, len(cols))
	fillJSONRowMap(m, r, cols, resultColumnKeys(cols), opts)
	return m
}

func resultColumnKeys(cols []string) []string {
	keys := cols
	copied := false
	for i, col := range cols {
		key := strings.ToLower(col)
		if key != col {
			if !copied {
				keys = slices.Clone(cols)
				copied = true
			}
			keys[i] = key
		}
	}
	return keys
}

func fillJSONRowMap(m map[string]any, r engine.Row, cols, keys []string, opts Options) {
	for i, c := range cols {
		m[c] = jsonValue(r[keys[i]], opts)
	}
}

// ExportJSON writes ResultSet rows as a JSON array of objects. Like
// ExportNDJSON, it encodes one row at a time instead of materializing a
// result-sized []map[string]any, so memory use stays proportional to a
// single row rather than the whole result set. Output uses the established
// encoding/json semantics, including the PrettyJSON setting.
func ExportJSON(w io.Writer, rs *engine.ResultSet, opts Options) error {
	return exportJSON(w, rs, opts)
}

// ExportNDJSON writes one JSON object per ResultSet row. Unlike ExportJSON it
// does not materialize a result-sized array, so it is suitable for pipes and
// large exports. Each line is independently valid JSON.
func ExportNDJSON(w io.Writer, rs *engine.ResultSet, opts Options) error {
	enc := json.NewEncoder(w)
	keys := resultColumnKeys(rs.Cols)
	m := make(map[string]any, len(rs.Cols))
	for _, r := range rs.Rows {
		fillJSONRowMap(m, r, rs.Cols, keys, opts)
		if err := enc.Encode(m); err != nil {
			return err
		}
	}
	return nil
}

// Write canonical geometry strings directly to string-aware destinations.
func writeGeometry(w io.Writer, value any) error {
	if text, ok := value.(string); ok {
		if !json.Valid([]byte(text)) {
			text = "null"
		}
		_, err := io.WriteString(w, text)
		return err
	}
	data := geometryCellBytes(value)
	if data == nil {
		_, err := io.WriteString(w, "null")
		return err
	}
	_, err := w.Write(data)
	return err
}

// geometryCellBytes resolves a result-cell value into raw JSON bytes
// describing a GeoJSON geometry object, handling every shape a GEOMETRY
// column's cell can hold: the canonical Go string produced by the engine's
// GEOMETRY column type, or the legacy json.RawMessage/[]byte shape produced
// by importers that predate that type (ImportGeoJSON, ImportOSM, ...) and
// bypass column coercion entirely. Returns nil for anything that isn't
// JSON, rather than erroring -- see the callers' "one bad cell shouldn't
// abort the whole export" policy.
func geometryCellBytes(v any) []byte {
	switch x := v.(type) {
	case string:
		if json.Valid([]byte(x)) {
			return []byte(x)
		}
		return nil
	case []byte:
		if json.Valid(x) {
			return x
		}
		return nil
	case json.RawMessage:
		if json.Valid(x) {
			return []byte(x)
		}
		return nil
	case map[string]any:
		b, err := json.Marshal(x)
		if err != nil {
			return nil
		}
		return b
	default:
		return nil
	}
}

func looksLikeGeoJSONGeometry(v any) bool {
	raw := geometryCellBytes(v)
	if raw == nil {
		return false
	}
	var probe struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return false
	}
	switch strings.ToLower(probe.Type) {
	case "point", "multipoint", "linestring", "multilinestring", "polygon", "multipolygon", "geometrycollection":
		return true
	default:
		return false
	}
}

// resolveGeometryColumn returns geomCol unchanged if set, otherwise
// auto-detects: exactly one column whose first non-null value looks like a
// GeoJSON geometry object. Zero or more than one candidate is an error --
// silently picking one of several candidates could export the wrong column.
func resolveGeometryColumn(rs *engine.ResultSet, geomCol string) (string, error) {
	if geomCol != "" {
		return geomCol, nil
	}
	var candidates []string
	for _, c := range rs.Cols {
		lc := strings.ToLower(c)
		for _, r := range rs.Rows {
			v := r[lc]
			if v == nil {
				continue
			}
			if looksLikeGeoJSONGeometry(v) {
				candidates = append(candidates, c)
			}
			break
		}
	}
	switch len(candidates) {
	case 1:
		return candidates[0], nil
	case 0:
		return "", fmt.Errorf("no geometry column found; pass an explicit column name")
	default:
		return "", fmt.Errorf("multiple candidate geometry columns %v; pass an explicit column name", candidates)
	}
}

// ExportGeoJSON writes ResultSet rows as an RFC 7946 GeoJSON
// FeatureCollection. geomCol names the column whose value becomes each
// Feature's "geometry"; every other selected column (except a redundant
// "geometry_type" column, if present -- ImportGeoJSON's own naming
// convention, so an imported-then-reselected table round-trips cleanly)
// becomes a "properties" entry. Pass "" for geomCol to auto-detect via
// resolveGeometryColumn.
//
// A row whose geometry cell is nil, or doesn't parse as JSON, becomes a
// Feature with "geometry": null (legal per RFC 7946 §3.2) rather than
// aborting the export -- one bad cell should not lose every other row.
func ExportGeoJSON(w io.Writer, rs *engine.ResultSet, geomCol string, opts Options) error {
	geomCol, err := resolveGeometryColumn(rs, geomCol)
	if err != nil {
		return fmt.Errorf("ExportGeoJSON: %w", err)
	}
	lowerGeomCol := strings.ToLower(geomCol)
	columns := geometryPropertyColumns(rs.Cols, lowerGeomCol)
	props := make(map[string]any, len(columns))

	if _, err := io.WriteString(w, `{"type":"FeatureCollection","features":[`); err != nil {
		return err
	}
	for i, r := range rs.Rows {
		if i > 0 {
			if _, err := io.WriteString(w, ","); err != nil {
				return err
			}
		}
		if _, err := io.WriteString(w, `{"type":"Feature","geometry":`); err != nil {
			return err
		}
		if err := writeGeometry(w, r[lowerGeomCol]); err != nil {
			return err
		}
		if _, err := io.WriteString(w, `,"properties":`); err != nil {
			return err
		}
		fillGeometryProperties(props, r, columns, opts)
		var b []byte
		if opts.PrettyJSON {
			b, err = json.MarshalIndent(props, "", "  ")
		} else {
			b, err = json.Marshal(props)
		}
		if err != nil {
			return err
		}
		if _, err := w.Write(b); err != nil {
			return err
		}
		if _, err := io.WriteString(w, "}"); err != nil {
			return err
		}
	}
	_, err = io.WriteString(w, "]}\n")
	return err
}

type geometryPropertyColumn struct{ name, key string }

func geometryPropertyColumns(cols []string, geomKey string) []geometryPropertyColumn {
	properties := make([]geometryPropertyColumn, 0, len(cols))
	for _, name := range cols {
		key := strings.ToLower(name)
		if key != geomKey && key != "geometry_type" {
			properties = append(properties, geometryPropertyColumn{name, key})
		}
	}
	return properties
}

func fillGeometryProperties(props map[string]any, row engine.Row, cols []geometryPropertyColumn, opts Options) {
	for _, col := range cols {
		props[col.name] = jsonValue(row[col.key], opts)
	}
}

type jsonBlob struct {
	Type string `json:"$tinysql"`
	Data []byte `json:"base64"`
}

func jsonValue(v any, opts Options) any {
	b, ok := v.([]byte)
	if !ok || strings.EqualFold(opts.JSONBinaryMode, "legacy-string") {
		return v
	}
	if b == nil {
		// The BLOB envelope has always encoded nil and empty BLOBs as "".
		b = []byte{}
	}
	return jsonBlob{Type: "blob", Data: b}
}

// ExportSQL writes ResultSet rows as INSERT statements for tableName.
func ExportSQL(w io.Writer, rs *engine.ResultSet, tableName string) error {
	if len(rs.Rows) == 0 {
		return nil
	}
	keys := resultColumnKeys(rs.Cols)
	stmt := []byte("INSERT INTO " + tableName + " (" + strings.Join(rs.Cols, ", ") + ") VALUES (")
	prefixLen := len(stmt)
	// Keep the INSERT prefix for reuse, even when a large literal spans
	// multiple writes. Small rows still take one write per statement.
	const chunkBytes = 16 << 10
	for _, r := range rs.Rows {
		stmt = stmt[:prefixLen]
		start := 0
		for i, key := range keys {
			if i > 0 {
				stmt = append(stmt, ", "...)
			}
			value := r[key]
			if typed, ok := value.(bson.Value); ok {
				value = typed.SQLValue()
			}
			if blob, ok := value.([]byte); ok && len(blob) > chunkBytes {
				stmt = append(stmt, "X'"...)
				for chunk := range slices.Chunk(blob, chunkBytes) {
					stmt = appendSQLHex(stmt, chunk)
					if err := writeSQLPart(w, stmt[start:]); err != nil {
						return err
					}
					stmt = stmt[:prefixLen]
					start = prefixLen
				}
				stmt = append(stmt, '\'')
			} else {
				stmt = appendSQLLiteral(stmt, value)
			}
		}
		stmt = append(stmt, ");\n"...)
		if err := writeSQLPart(w, stmt[start:]); err != nil {
			return err
		}
	}
	return nil
}

func writeSQLPart(w io.Writer, data []byte) error {
	n, err := w.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

func appendSQLHex(dst, data []byte) []byte {
	const digits = "0123456789ABCDEF"
	dst = slices.Grow(dst, 2*len(data)+1)
	for _, b := range data {
		dst = append(dst, digits[b>>4], digits[b&15])
	}
	return dst
}

func appendSQLLiteral(dst []byte, v any) []byte {
	switch t := v.(type) {
	case nil:
		return append(dst, "NULL"...)
	case string:
		return appendSQLText(dst, t)
	case json.RawMessage:
		// JSON and GEOMETRY columns use SQL text literals.
		return appendSQLText(dst, string(t))
	case time.Time:
		dst = t.AppendFormat(append(dst, '\''), time.RFC3339)
		return append(dst, '\'')
	case []byte:
		dst = appendSQLHex(append(dst, "X'"...), t)
		return append(dst, '\'')
	case bool:
		return strconv.AppendBool(dst, t)
	case int:
		return strconv.AppendInt(dst, int64(t), 10)
	case int8:
		return strconv.AppendInt(dst, int64(t), 10)
	case int16:
		return strconv.AppendInt(dst, int64(t), 10)
	case int32:
		return strconv.AppendInt(dst, int64(t), 10)
	case int64:
		return strconv.AppendInt(dst, t, 10)
	case uint:
		return strconv.AppendUint(dst, uint64(t), 10)
	case uint8:
		return strconv.AppendUint(dst, uint64(t), 10)
	case uint16:
		return strconv.AppendUint(dst, uint64(t), 10)
	case uint32:
		return strconv.AppendUint(dst, uint64(t), 10)
	case uint64:
		return strconv.AppendUint(dst, t, 10)
	case float32:
		return strconv.AppendFloat(dst, float64(t), 'f', -1, 32)
	case float64:
		return strconv.AppendFloat(dst, t, 'f', -1, 64)
	default:
		return append(dst, valueToString(v, "base64")...)
	}
}

func appendSQLText(dst []byte, value string) []byte {
	dst = append(dst, '\'')
	for {
		before, after, found := strings.Cut(value, "'")
		dst = append(dst, before...)
		if !found {
			return append(dst, '\'')
		}
		dst = append(dst, "''"...)
		value = after
	}
}

// ExportXML writes ResultSet as simple XML: <rows><row><col>value</col>...</row>...</rows>
func ExportXML(w io.Writer, rs *engine.ResultSet) error {
	out := bufio.NewWriter(w)
	// bufio.Writer returns any buffered write error when a row is flushed.
	write := func(s string) { _, _ = out.WriteString(s) }
	write("<rows>")
	keys := resultColumnKeys(rs.Cols)
	type fieldTags struct{ start, end string }
	tags := make([]fieldTags, len(keys))
	for i, col := range rs.Cols {
		if col == "" {
			// encoding/xml used the row field name when XMLName was empty.
			col = "Fields"
		}
		tags[i] = fieldTags{"\n    <" + col + ">", "</" + col + ">"}
	}
	var fields textFields
	for _, r := range rs.Rows {
		write("\n  <row>")
		for i, key := range keys {
			write(tags[i].start)
			if err := fields.write(out, r[key]); err != nil {
				return err
			}
			write(tags[i].end)
		}
		if len(keys) > 0 {
			write("\n  ")
		}
		write("</row>")
	}
	if len(rs.Rows) > 0 {
		write("\n")
	}
	write("</rows>")
	return out.Flush()
}

// Keep only small projection maps. Aliased results must retain all their
// maps until Encode returns because the legacy wire format is one message.
// Never pool caller-owned rows or let a previous export retain cell data.
type gobProjection struct{ rows []engine.Row }

var gobProjections = sync.Pool{New: func() any { return new(gobProjection) }}

func (p *gobProjection) release(n int) {
	for _, row := range p.rows[:n] {
		clear(row)
	}
	gobProjections.Put(p)
}

func (p *gobProjection) project(rs *engine.ResultSet, keys []string) []engine.Row {
	if len(p.rows) < len(rs.Rows) {
		p.rows = slices.Grow(p.rows, len(rs.Rows)-len(p.rows))
	}
	for len(p.rows) < len(rs.Rows) {
		p.rows = append(p.rows, make(engine.Row, len(keys)))
	}
	rows := p.rows[:len(rs.Rows)]
	for i, src := range rs.Rows {
		for j, name := range rs.Cols {
			rows[i][name] = src[keys[j]]
		}
	}
	return rows
}

// encoding/gob trusts the writer's byte count. Preserve an explicit
// short-write error even when the underlying writer returns nil.
type gobWriter struct{ io.Writer }

func (w gobWriter) Write(b []byte) (int, error) {
	n, err := w.Writer.Write(b)
	if n != len(b) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}

// ExportGOB encodes the ResultSet.Rows using gob to w.
func ExportGOB(w io.Writer, rs *engine.ResultSet) error {
	keys := resultColumnKeys(rs.Cols)
	// Duplicate display names can otherwise mask an unselected cell when
	// the source map happens to have the same size as the projection.
	reuse := slices.Equal(keys, rs.Cols) && distinctColumns(keys)
	rows := rs.Rows
	if !reuse && len(rows) > 0 && len(rows) <= 2048 && len(keys) <= 8 {
		p := gobProjections.Get().(*gobProjection)
		rows = p.project(rs, keys)
		defer p.release(len(rows))
	} else {
		copied := false
		for i, r := range rs.Rows {
			if reuse && gobRowMatchesColumns(r, keys) {
				continue
			}
			if !copied {
				rows = slices.Clone(rs.Rows)
				copied = true
			}
			m := make(engine.Row, len(keys))
			for j, col := range rs.Cols {
				m[col] = r[keys[j]]
			}
			rows[i] = m
		}
	}
	return gob.NewEncoder(gobWriter{w}).Encode(struct {
		Cols []string
		Rows []engine.Row
	}{rs.Cols, rows})
}

func distinctColumns(cols []string) bool {
	seen := make(map[string]struct{}, len(cols))
	for _, col := range cols {
		if _, ok := seen[col]; ok {
			return false
		}
		seen[col] = struct{}{}
	}
	return true
}

func gobRowMatchesColumns(row engine.Row, cols []string) bool {
	if len(row) != len(cols) {
		return false
	}
	for _, col := range cols {
		if _, ok := row[col]; !ok {
			return false
		}
	}
	return true
}
