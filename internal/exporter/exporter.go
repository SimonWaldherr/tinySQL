package exporter

import (
	"bufio"
	"crypto/sha256"
	"encoding/base64"
	"encoding/csv"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func init() {
	// Register common concrete types stored in engine.Row (used as interface{}).
	gob.Register(time.Time{})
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
	var encoded []byte
	for _, row := range rows {
		for _, cell := range row {
			encoded = appendManifestCell(encoded[:0], cell)
			h.Write(encoded)
		}
		h.Write([]byte{0xff}) // row boundary distinct from all cell encodings
	}
	return hex.EncodeToString(h.Sum(nil))
}

func appendManifestCell(dst []byte, v any) []byte {
	var kind, value string
	switch x := v.(type) {
	case nil:
		kind = "null"
	case []byte:
		dst = append(dst, "blob:"...)
		dst = strconv.AppendInt(dst, int64(base64.StdEncoding.EncodedLen(len(x))), 10)
		dst = append(dst, ':')
		return append(base64.StdEncoding.AppendEncode(dst, x), 0)
	case time.Time:
		kind, value = "time", x.UTC().Format(time.RFC3339Nano)
	case string:
		kind, value = "string", x
	case int:
		kind, value = "int", strconv.Itoa(x)
	case float64:
		kind, value = "float64", strconv.FormatFloat(x, 'g', -1, 64)
	case bool:
		kind, value = "bool", strconv.FormatBool(x)
	default:
		kind, value = fmt.Sprintf("%T", v), fmt.Sprint(v)
	}
	dst = append(dst, kind...)
	dst = append(dst, ':')
	dst = strconv.AppendInt(dst, int64(len(value)), 10)
	dst = append(dst, ':')
	dst = append(dst, value...)
	return append(dst, 0)
}

func valueToString(v any, binaryEncoding string) string {
	if v == nil {
		return ""
	}
	switch t := v.(type) {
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
		text.WriteString("hex:")
		for chunk := range slices.Chunk(blob, len(scratch)/2) {
			n := hex.Encode(scratch[:], chunk)
			text.Write(scratch[:n])
		}
	} else {
		text.Grow(len("base64:") + base64.StdEncoding.EncodedLen(len(blob)))
		text.WriteString("base64:")
		// Make every non-final chunk divisible by three so padding only
		// occurs at the end of the value.
		for chunk := range slices.Chunk(blob, len(scratch)/4*3) {
			base64.StdEncoding.Encode(scratch[:], chunk)
			text.Write(scratch[:base64.StdEncoding.EncodedLen(len(chunk))])
		}
	}
	return text.String()
}

// ExportCSV writes ResultSet rows as CSV to w. Column order is preserved.
func ExportCSV(w io.Writer, rs *engine.ResultSet, opts Options) error {
	csvw := csv.NewWriter(w)
	if opts.CSVDelimiter != 0 {
		csvw.Comma = opts.CSVDelimiter
	}
	if !opts.CSVNoHeader {
		if err := csvw.Write(rs.Cols); err != nil {
			return err
		}
	}
	keys := resultColumnKeys(rs.Cols)
	row := make([]string, len(rs.Cols))
	for _, r := range rs.Rows {
		for i, key := range keys {
			row[i] = valueToString(r[key], opts.BinaryEncoding)
		}
		if err := csvw.Write(row); err != nil {
			return err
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
		geomBytes := geometryCellBytes(r[lowerGeomCol])
		if geomBytes == nil {
			if _, err := io.WriteString(w, "null"); err != nil {
				return err
			}
		} else if _, err := w.Write(geomBytes); err != nil {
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
	for _, r := range rs.Rows {
		stmt = stmt[:prefixLen]
		for i, key := range keys {
			if i > 0 {
				stmt = append(stmt, ", "...)
			}
			stmt = appendSQLLiteral(stmt, r[key])
		}
		stmt = append(stmt, ");\n"...)
		if _, err := w.Write(stmt); err != nil {
			return err
		}
	}
	return nil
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
		const hex = "0123456789ABCDEF"
		dst = append(dst, "X'"...)
		for _, b := range t {
			dst = append(dst, hex[b>>4], hex[b&15])
		}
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
	for _, r := range rs.Rows {
		write("\n  <row>")
		for i, key := range keys {
			write(tags[i].start)
			if err := xml.EscapeText(out, []byte(valueToString(r[key], "base64"))); err != nil {
				return err
			}
			write(tags[i].end)
		}
		if len(keys) > 0 {
			write("\n  ")
		}
		write("</row>")
		if err := out.Flush(); err != nil {
			return err
		}
	}
	if len(rs.Rows) > 0 {
		write("\n")
	}
	write("</rows>")
	return out.Flush()
}

// ExportGOB encodes the ResultSet.Rows using gob to w.
func ExportGOB(w io.Writer, rs *engine.ResultSet) error {
	enc := gob.NewEncoder(w)
	// Encode column order and rows; decoding side should expect the same shape.
	wrapper := struct {
		Cols []string
		Rows []map[string]any
	}{
		Cols: rs.Cols,
		Rows: make([]map[string]any, len(rs.Rows)),
	}
	keys := resultColumnKeys(rs.Cols)
	sameSpelling := slices.Equal(rs.Cols, keys)
	for i, r := range rs.Rows {
		// ResultSet rows normally already contain exactly the lower-case display
		// columns. Reuse that map directly; GOB only reads it during this call.
		// Aliased/qualified projections retain the compatibility path below,
		// which rewrites keys to their display spelling and filters extras.
		if sameSpelling && gobRowMatchesColumns(r, keys) {
			wrapper.Rows[i] = map[string]any(r)
			continue
		}
		m := make(map[string]any, len(rs.Cols))
		for i, c := range rs.Cols {
			m[c] = r[keys[i]]
		}
		wrapper.Rows[i] = m
	}
	return enc.Encode(wrapper)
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
