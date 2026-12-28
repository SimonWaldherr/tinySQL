//go:build !tinysql_minimal

package tinysql_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	ts "github.com/SimonWaldherr/tinySQL"
	"github.com/SimonWaldherr/tinySQL/exporter"
)

func TestStructuredImports(t *testing.T) {
	for ext, input := range map[string]string{
		"json": "\xef\xbb\xbf{\n \"id\": 9007199254740993,\n \"meta\":{\"tags\":[\"a\",\"München\"]}\n}\n{\"id\":2,\"late\":true}",
		"yaml": "id: 9007199254740993\nmeta: {tags: [a, München]}\n---\n- id: 2\n  late: true\n",
		"toml": "[[data]]\nid=9007199254740993\nmeta.tags=['a','München']\n[[data]]\nid=2\nlate=true\n",
	} {
		t.Run(ext, func(t *testing.T) {
			db := ts.NewDB()
			defer db.Close()
			path := filepath.Join(t.TempDir(), "items."+ext)
			if err := os.WriteFile(path, []byte(input), 0600); err != nil {
				t.Fatal(err)
			}
			res, err := ts.ImportFile(t.Context(), db, "default", "items", path, &ts.ImportOptions{BatchSize: 1, SampleRecords: 2})
			if err != nil || res.RowsInserted != 2 || strings.Join(res.ColumnNames, ",") != "id,late,meta" {
				t.Fatalf("import %+v %v", res, err)
			}
			rs, err := ts.Execute(t.Context(), db, "default", ts.MustParseSQL("SELECT id, late, JSON_GET(meta, 'tags[1]') AS tag FROM items ORDER BY id"))
			if err != nil || len(rs.Rows) != 2 || rs.Rows[0]["late"] != true || rs.Rows[0]["tag"] != nil || rs.Rows[1]["tag"] != "München" || fmt.Sprint(rs.Rows[1]["id"]) != "9007199254740993" {
				t.Fatalf("rows %+v %v", rs, err)
			}
		})
	}
}

func TestStructuredFunctions(t *testing.T) {
	db := ts.NewDB()
	defer db.Close()
	for expr, want := range map[string]any{
		`YAML_GET('layers: [{id: roads}]','layers[0].id')`:       "roads",
		`YAML_GET('Title: "North" # note','title')`:              "North",
		`TOML_GET('layers = [{id="roads"}]', 'layers.0.id')`:     "roads",
		`JSON_GET('{"layers":[{"id":"roads"}]}','layers[0].id')`: "roads",
		`JSON_EXTRACT('{"s":"a"} trailing','s')`:                 nil,
		`TOML_GET('id=2','absent')`:                              nil,
		`YAML_GET(NULL,'absent')`:                                nil,
	} {
		rs, err := ts.Execute(t.Context(), db, "default", ts.MustParseSQL("SELECT "+expr+" AS field"))
		if err != nil || len(rs.Rows) != 1 || rs.Rows[0]["field"] != want {
			t.Errorf("%s: %+v %v", expr, rs, err)
		}
	}
	for _, expr := range []string{`YAML_PARSE('x: [')`, `TOML_PARSE('x=')`} {
		if _, err := ts.Execute(t.Context(), db, "default", ts.MustParseSQL("SELECT "+expr)); err == nil {
			t.Errorf("accepted %s", expr)
		}
	}
}

func TestStructuredExportRoundTrip(t *testing.T) {
	db := ts.NewDB()
	defer db.Close()
	rs := &ts.ResultSet{Cols: []string{"ID", "name"}}
	for i := range 270 {
		rs.Rows = append(rs.Rows, ts.Row{"id": i, "name": fmt.Sprintf("a: %d", i)})
	}
	for _, format := range []string{"yaml", "toml"} {
		var buf bytes.Buffer
		write, read := exporter.ExportYAML, ts.ImportYAML
		if format == "toml" {
			write, read = exporter.ExportTOML, ts.ImportTOML
		}
		if err := write(&buf, rs); err != nil {
			t.Fatal(err)
		}
		res, err := read(t.Context(), db, "default", format+"_items", &buf, &ts.ImportOptions{BatchSize: 23, SampleRecords: 3})
		if err != nil || res.RowsInserted != 270 {
			t.Fatalf("%s: %+v %v", format, res, err)
		}
		out, err := ts.Execute(t.Context(), db, "default", ts.MustParseSQL("SELECT name FROM "+format+"_items WHERE id=269"))
		if err != nil || len(out.Rows) != 1 || out.Rows[0]["name"] != "a: 269" {
			t.Fatalf("%s: %+v %v", format, out, err)
		}
	}
	rs.Rows[0]["name"] = nil
	if exporter.ExportTOML(&bytes.Buffer{}, rs) == nil {
		t.Fatal("lost NULL")
	}
}

func TestStructuredDocumentLimitsAndErrors(t *testing.T) {
	db := ts.NewDB()
	defer db.Close()
	for i, tc := range []struct {
		read func(context.Context, *ts.DB, string, string, io.Reader, *ts.ImportOptions) (*ts.ImportResult, error)
		text string
	}{
		{ts.ImportJSON, `[{"a":1}] trailing`},
		{ts.ImportYAML, "a: 1\n---\nx: ["},
		{ts.ImportYAML, "a: {1: value}"},
		{ts.ImportTOML, "key = 1\nkey = 2"},
	} {
		if _, err := tc.read(t.Context(), db, "default", fmt.Sprintf("bad%d", i), strings.NewReader(tc.text), nil); err == nil {
			t.Errorf("accepted %q", tc.text)
		}
	}
	for _, tc := range []struct {
		read func(context.Context, *ts.DB, string, string, io.Reader, *ts.ImportOptions) (*ts.ImportResult, error)
		text string
	}{{ts.ImportJSON, `{"a":123}`}, {ts.ImportYAML, "name: value"}, {ts.ImportTOML, "name='value'"}} {
		_, err := tc.read(t.Context(), db, "default", "limited", strings.NewReader(tc.text), &ts.ImportOptions{MaxInputBytes: 3})
		if err == nil {
			t.Fatalf("ignored input limit for %q", tc.text)
		}
	}
	src := "{\"a\": {\"b\": \"}\"},\n\"name\": \"X\"}\n{\"name\":\"Y\"}"
	res, err := ts.ImportJSON(t.Context(), db, "default", "mixed_json", strings.NewReader(src), nil)
	if err != nil || res.RowsInserted != 2 {
		t.Fatalf("mixed JSON: %+v %v", res, err)
	}
}

func TestStructuredRecordPath(t *testing.T) {
	for ext, text := range map[string]string{
		"json": `{"info":{"n":2},"groups":[{},{"items":[{"id":9007199254740993},{"id":2}],"name":"x"},{}],"after":[1]}`,
		"yaml": "groups: [{}, {items: [{id: 9007199254740993}]}]\n---\ngroups: [{}, {items: [{id: 2}]}]\n",
		"toml": "info.n=2\n[[groups]]\n[[groups]]\nname='x'\n[[groups.items]]\nid=9007199254740993\n[[groups.items]]\nid=2\n",
	} {
		t.Run(ext, func(t *testing.T) {
			db := ts.NewDB()
			defer db.Close()
			var buf bytes.Buffer
			gz := gzip.NewWriter(&buf)
			if _, err := io.WriteString(gz, text); err != nil {
				t.Fatal(err)
			}
			if err := gz.Close(); err != nil {
				t.Fatal(err)
			}
			file := filepath.Join(t.TempDir(), "items."+ext+".gz")
			if err := os.WriteFile(file, buf.Bytes(), 0600); err != nil {
				t.Fatal(err)
			}
			opts := &ts.ImportOptions{RecordPath: "groups.1.items", BatchSize: 1, SampleRecords: 1}
			res, err := ts.ImportFile(t.Context(), db, "default", "", file, opts)
			if err != nil || res.RowsInserted != 2 || strings.Join(res.ColumnNames, ",") != "id" {
				t.Fatalf("import %v: %v", res, err)
			}
			rs, err := ts.Execute(t.Context(), db, "default", ts.MustParseSQL("SELECT id FROM items ORDER BY id"))
			if err != nil || len(rs.Rows) != 2 || fmt.Sprint(rs.Rows[1]["id"]) != "9007199254740993" {
				t.Fatalf("rows %v: %v", rs, err)
			}
			opts.MaxInputBytes = 10
			if _, err := ts.ImportFile(t.Context(), db, "default", "limited", file, opts); err == nil {
				t.Fatal("ignored size limit on decompressed data")
			}
		})
	}
}

type documentWriteFailure struct{}

func (documentWriteFailure) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestStructuredStreamExport(t *testing.T) {
	db := ts.NewDB()
	defer db.Close()
	var input strings.Builder
	for i := range 261 {
		fmt.Fprintf(&input, "{\"id\":%d,\"name\":\"München & <rail> %d\"}\n", i, i)
	}
	if _, err := ts.ImportJSON(t.Context(), db, "default", "docs", strings.NewReader(input.String()), nil); err != nil {
		t.Fatal(err)
	}
	for _, format := range []string{"json", "pretty", "ndjson", "yaml", "toml"} {
		t.Run(format, func(t *testing.T) {
			opts := exporter.Options{PrettyJSON: format == "pretty"}
			export := func(w io.Writer, rs *ts.ResultSet) error {
				switch format {
				case "ndjson":
					return exporter.ExportNDJSON(w, rs, opts)
				case "yaml":
					return exporter.ExportYAML(w, rs)
				case "toml":
					return exporter.ExportTOML(w, rs)
				default:
					return exporter.ExportJSON(w, rs, opts)
				}
			}
			write := func(w io.Writer, stmt ts.Statement) error {
				stream, err := ts.ExecuteStreamWithOptions(t.Context(), db, "default", stmt, ts.StreamOptions{Buffer: 0})
				if err != nil {
					t.Fatal(err)
				}
				defer stream.Close()
				switch format {
				case "ndjson":
					return exporter.ExportNDJSONStream(w, stream, opts)
				case "yaml":
					return exporter.ExportYAMLStream(w, stream)
				case "toml":
					return exporter.ExportTOMLStream(w, stream)
				default:
					return exporter.ExportJSONStream(w, stream, opts)
				}
			}
			for _, count := range []int{0, 1, 128, 129, 261} {
				stmt := ts.MustParseSQL(fmt.Sprintf("SELECT id AS ID, name FROM docs WHERE id < %d", count))
				rs, err := ts.Execute(t.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != count {
					t.Fatalf("read %d: %v", count, err)
				}
				var want, got bytes.Buffer
				if err := export(&want, rs); err != nil {
					t.Fatal(err)
				}
				if err := write(&got, stmt); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got.Bytes(), want.Bytes()) {
					t.Errorf("%d rows: stream %.95q (%d bytes), result %.95q (%d bytes)", count, got.String(), got.Len(), want.String(), want.Len())
				}
			}
			if err := write(documentWriteFailure{}, ts.MustParseSQL("SELECT * FROM docs")); err == nil {
				t.Fatal("ignored writer failure")
			}
		})
	}
}
