package exporter

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func makeSample() *engine.ResultSet {
	now := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	return &engine.ResultSet{
		Cols: []string{"id", "name", "active", "created_at"},
		Rows: []engine.Row{
			{"id": 1, "name": "alice", "active": true, "created_at": now},
			{"id": 2, "name": "bob", "active": false, "created_at": now},
		},
	}
}

func TestExportCSV(t *testing.T) {
	rs := makeSample()
	var buf bytes.Buffer
	if err := ExportCSV(&buf, rs, Options{}); err != nil {
		t.Fatalf("ExportCSV failed: %v", err)
	}
	out := buf.String()
	if out == "" {
		t.Fatalf("CSV output empty")
	}
	if !bytes.Contains(buf.Bytes(), []byte("id,name,active")) {
		t.Fatalf("CSV missing header: %s", out)
	}
}

func TestExportJSON(t *testing.T) {
	rs := makeSample()
	var buf bytes.Buffer
	if err := ExportJSON(&buf, rs, Options{PrettyJSON: false}); err != nil {
		t.Fatalf("ExportJSON failed: %v", err)
	}
	var arr []map[string]any
	if err := json.Unmarshal(buf.Bytes(), &arr); err != nil {
		t.Fatalf("JSON unmarshal failed: %v", err)
	}
	if len(arr) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(arr))
	}
}

// TestExportJSONStreamingMatchesBuffered pins ExportJSON's row-at-a-time
// implementation to byte-identical output with the naive "build a
// []map[string]any, then json.Encoder.Encode it once" approach it replaced.
// It covers zero rows, one row, multiple rows and BLOB envelopes, in both
// compact and PrettyJSON modes.
func TestExportJSONStreamingMatchesBuffered(t *testing.T) {
	bufferedJSON := func(t *testing.T, rs *engine.ResultSet, opts Options) string {
		t.Helper()
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		if opts.PrettyJSON {
			enc.SetIndent("", "  ")
		}
		out := make([]map[string]any, len(rs.Rows))
		for i, r := range rs.Rows {
			m := make(map[string]any, len(rs.Cols))
			for _, c := range rs.Cols {
				m[c] = jsonValue(r[strings.ToLower(c)], opts)
			}
			out[i] = m
		}
		if err := enc.Encode(out); err != nil {
			t.Fatalf("buffered encode: %v", err)
		}
		return buf.String()
	}

	cases := []struct {
		name string
		rs   *engine.ResultSet
	}{
		{"empty", &engine.ResultSet{Cols: []string{"id"}, Rows: nil}},
		{"single", &engine.ResultSet{Cols: []string{"id", "name"}, Rows: []engine.Row{{"id": 1, "name": "alice"}}}},
		{"multi", makeSample()},
		{"blob", &engine.ResultSet{Cols: []string{"payload"}, Rows: []engine.Row{{"payload": []byte{0x00, 0xff}}}}},
	}
	for _, tc := range cases {
		for _, pretty := range []bool{false, true} {
			opts := Options{PrettyJSON: pretty}
			want := bufferedJSON(t, tc.rs, opts)

			var got bytes.Buffer
			if err := ExportJSON(&got, tc.rs, opts); err != nil {
				t.Fatalf("%s pretty=%v: ExportJSON: %v", tc.name, pretty, err)
			}
			if got.String() != want {
				t.Fatalf("%s pretty=%v:\n got=%q\nwant=%q", tc.name, pretty, got.String(), want)
			}
		}
	}
}

func TestExportNDJSON(t *testing.T) {
	var buf bytes.Buffer
	if err := ExportNDJSON(&buf, makeSample(), Options{}); err != nil {
		t.Fatalf("ExportNDJSON failed: %v", err)
	}
	dec := json.NewDecoder(&buf)
	count := 0
	for dec.More() {
		var row map[string]any
		if err := dec.Decode(&row); err != nil {
			t.Fatalf("decode NDJSON row: %v", err)
		}
		count++
	}
	if count != 2 {
		t.Fatalf("expected 2 NDJSON rows, got %d", count)
	}
}

func TestExportSQL(t *testing.T) {
	rs := &engine.ResultSet{
		Cols: []string{"ID", "name", "created_at", "payload", "geom"},
		Rows: []engine.Row{
			{
				"id":         1,
				"name":       "O'Hara",
				"created_at": time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC),
				"payload":    []byte{0xab, 0x27, 0xff},
				"geom":       json.RawMessage(`{"type":"Point","coordinates":[1,2]}`),
			},
			{"id": 2, "name": nil},
		},
	}
	var buf bytes.Buffer
	if err := ExportSQL(&buf, rs, "people"); err != nil {
		t.Fatalf("ExportSQL failed: %v", err)
	}
	const prefix = "INSERT INTO people (ID, name, created_at, payload, geom) VALUES "
	want := prefix + `(1, 'O''Hara', '2020-01-02T03:04:05Z', X'AB27FF', '{"type":"Point","coordinates":[1,2]}');` + "\n" +
		prefix + "(2, NULL, NULL, NULL, NULL);\n"
	if buf.String() != want {
		t.Fatalf("got %q, want %q", buf.String(), want)
	}
}

func TestExportBinaryValuesAreUnambiguous(t *testing.T) {
	rs := &engine.ResultSet{Cols: []string{"payload"}, Rows: []engine.Row{{"payload": []byte{0x00, 0xff}}}}

	var csvBuf bytes.Buffer
	if err := ExportCSV(&csvBuf, rs, Options{}); err != nil {
		t.Fatalf("ExportCSV: %v", err)
	}
	if !bytes.Contains(csvBuf.Bytes(), []byte("base64:AP8=")) {
		t.Fatalf("CSV BLOB = %q", csvBuf.String())
	}

	var jsonBuf bytes.Buffer
	if err := ExportJSON(&jsonBuf, rs, Options{}); err != nil {
		t.Fatalf("ExportJSON: %v", err)
	}
	if !bytes.Contains(jsonBuf.Bytes(), []byte(`"$tinysql":"blob"`)) || !bytes.Contains(jsonBuf.Bytes(), []byte(`"base64":"AP8="`)) {
		t.Fatalf("JSON BLOB envelope = %q", jsonBuf.String())
	}
}

func TestBinaryRenderingAcrossChunks(t *testing.T) {
	data := make([]byte, 1027)
	for i := range data {
		data[i] = byte(i)
	}
	if got, want := valueToString(data, "base64"), "base64:"+base64.StdEncoding.EncodeToString(data); got != want {
		t.Fatal("base64 output differs from whole-value encoding")
	}
	if got, want := valueToString(data, "HEX"), "hex:"+hex.EncodeToString(data); got != want {
		t.Fatal("hex output differs from whole-value encoding")
	}
}

func TestExportTableManifest(t *testing.T) {
	db := storage.NewDB()
	table := storage.NewTable("places", []storage.Column{
		{Name: "name", Type: storage.TextType, DeclaredType: "VARCHAR(80)", Affinity: storage.AffinityText, NotNull: true},
		{Name: "payload", Type: storage.BlobType},
	}, false)
	table.Rows = append(table.Rows, []any{"Bayern", []byte{0x01, 0x02}})
	if err := db.Put("default", table); err != nil {
		t.Fatalf("put: %v", err)
	}
	var buf bytes.Buffer
	if err := ExportTableManifest(&buf, db, "default", "places"); err != nil {
		t.Fatalf("ExportTableManifest: %v", err)
	}
	var manifest TableManifest
	if err := json.Unmarshal(buf.Bytes(), &manifest); err != nil {
		t.Fatalf("manifest JSON: %v", err)
	}
	if manifest.FormatVersion != 1 || manifest.TextEncoding != "utf-8" || manifest.RowCount != 1 || manifest.DataSHA256 == "" {
		t.Fatalf("manifest = %#v", manifest)
	}
	if manifest.Columns[0].DeclaredType != "VARCHAR(80)" || !manifest.Columns[0].NotNull {
		t.Fatalf("schema manifest = %#v", manifest.Columns)
	}
}

func TestManifestFingerprintMatchesOriginalEncoding(t *testing.T) {
	type code int
	rows := [][]any{
		{nil, []byte(nil), []byte{0xab, 0x27, 0xff}, true, code(4), int64(-123)},
		{strings.Repeat("x", 4095), bytes.Repeat([]byte{0xff, 0, 1}, 4097), 42},
		{make([]byte, 3071), make([]byte, 3073), strings.Repeat("🍏", 4100), false},
		{time.Date(2026, 2, 24, 16, 5, 6, 7, time.FixedZone("zone", 3600)), "a:b\x00é", -25, math.Copysign(0, -1), 1.25e42},
		{},
	}
	h := sha256.New()
	for _, row := range rows {
		for _, cell := range row {
			var kind, value string
			switch x := cell.(type) {
			case nil:
				kind = "null"
			case []byte:
				kind, value = "blob", base64.StdEncoding.EncodeToString(x)
			case time.Time:
				kind, value = "time", x.UTC().Format(time.RFC3339Nano)
			default:
				kind, value = fmt.Sprintf("%T", cell), fmt.Sprint(cell)
			}
			fmt.Fprintf(h, "%s:%d:%s\x00", kind, len(value), value)
		}
		h.Write([]byte{0xff})
	}
	if got, want := tableDataSHA256(rows), fmt.Sprintf("%x", h.Sum(nil)); got != want {
		t.Fatalf("fingerprint = %s, want %s", got, want)
	}
}

func TestExportXML(t *testing.T) {
	rs := makeSample()
	rs.Rows[0]["name"] = "a<&\nb"
	delete(rs.Rows[1], "name")
	var buf bytes.Buffer
	if err := ExportXML(&buf, rs); err != nil {
		t.Fatalf("ExportXML failed: %v", err)
	}
	var xr struct {
		Rows []struct {
			ID   int    `xml:"id"`
			Name string `xml:"name"`
		} `xml:"row"`
	}
	if err := xml.Unmarshal(buf.Bytes(), &xr); err != nil {
		t.Fatalf("XML unmarshal failed: %v", err)
	}
	if len(xr.Rows) != 2 {
		t.Fatalf("expected 2 xml rows, got %d", len(xr.Rows))
	}
	if xr.Rows[0].ID != 1 || xr.Rows[0].Name != "a<&\nb" || xr.Rows[1].ID != 2 || xr.Rows[1].Name != "" {
		t.Fatalf("unexpected XML values: %+v", xr.Rows)
	}
}

func TestExportXMLPreservesEscapingAndEmptyFields(t *testing.T) {
	rs := &engine.ResultSet{
		Cols: []string{"Name", "", "Data"},
		Rows: []engine.Row{
			{"name": "a<&\nb", "data": []byte{0, 0xff}},
			nil,
		},
	}
	const want = `<rows>
  <row>
    <Name>a&lt;&amp;&#xA;b</Name>
    <Fields></Fields>
    <Data>base64:AP8=</Data>
  </row>
  <row>
    <Name></Name>
    <Fields></Fields>
    <Data></Data>
  </row>
</rows>`
	var got bytes.Buffer
	if err := ExportXML(&got, rs); err != nil {
		t.Fatal(err)
	}
	if got.String() != want {
		t.Fatalf("exported XML:\n%s\nwant:\n%s", got.String(), want)
	}
}

func TestExportGOB(t *testing.T) {
	rs := makeSample()
	rs.Cols[0] = "ID"
	rs.Rows[0]["unselected"] = "filtered"
	var buf bytes.Buffer
	if err := ExportGOB(&buf, rs); err != nil {
		t.Fatalf("ExportGOB failed: %v", err)
	}
	dec := gob.NewDecoder(&buf)
	var got struct {
		Cols []string
		Rows []map[string]any
	}
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("gob decode failed: %v", err)
	}
	if len(got.Rows) != 2 || got.Cols[0] != "ID" || got.Rows[0]["ID"] != 1 {
		t.Fatalf("unexpected GOB projection: %#v", got)
	}
	if len(got.Rows[0]) != len(rs.Cols) {
		t.Fatalf("GOB projection leaked unselected cells: %#v", got.Rows[0])
	}
}

type xmlWriteCounter struct{ calls int }

func (w *xmlWriteCounter) Write(p []byte) (int, error) {
	w.calls++
	return len(p), nil
}

func TestXMLBufferedWrites(t *testing.T) {
	rs := benchmarkResultSet(1000)
	var w xmlWriteCounter
	if err := ExportXML(&w, rs); err != nil {
		t.Fatal(err)
	}
	if w.calls >= len(rs.Rows) {
		t.Fatalf("%d writes for %d rows", w.calls, len(rs.Rows))
	}
	if err := ExportXML(&jsonExportLimitedWriter{remaining: 1}, makeSample()); err != errJSONExportWrite {
		t.Fatalf("final flush error = %v", err)
	}
}

func TestExportSQLMediaChunks(t *testing.T) {
	data := bytes.Repeat([]byte{0, 0xff, 0x27, 0x80}, (16<<10)+1)
	rs := &engine.ResultSet{Cols: []string{"a", "label", "b"}, Rows: []engine.Row{
		{"a": data, "label": "O'Hara", "b": data[:16385]},
		{"a": data[:16384], "label": "two", "b": []byte{}},
		{"a": nil, "label": "three", "b": data},
	}}
	var got bytes.Buffer
	if err := ExportSQL(&got, rs, "files"); err != nil {
		t.Fatal(err)
	}
	const prefix = "INSERT INTO files (a, label, b) VALUES ("
	want := fmt.Sprintf("%sX'%X', 'O''Hara', X'%X');\n%sX'%X', 'two', X'');\n%sNULL, 'three', X'%X');\n", prefix, data, data[:16385], prefix, data[:16384], prefix, data)
	if got.String() != want {
		t.Fatal("SQL differs across BLOB chunk or row boundary")
	}
	writer := &jsonExportLimitedWriter{remaining: 40000}
	if err := ExportSQL(writer, rs, "files"); err != errJSONExportWrite || writer.String() != want[:40000] {
		t.Fatalf("SQL partial write: %v, %d bytes", err, writer.Len())
	}
}
