//go:build js && wasm

package main

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"syscall/js"
	"testing"

	tinysql "github.com/SimonWaldherr/tinySQL"
)

func TestResultRowsToJSNormalization(t *testing.T) {
	columns := []string{"ID", "Name", "Missing", "ID", "Bytes", "Null", "Ünicode"}
	rows := []tinysql.Row{{"id": int64(42), "name": "Ada", "bytes": []byte{1, 2}, "null": nil, "ünicode": "<&"}}
	want := map[string]interface{}{"ID": int64(42), "Name": "Ada", "Missing": nil, "Bytes": "[1 2]", "Null": nil, "Ünicode": "<&"}
	got := resultRowsToJS(columns, rows)
	if len(got) != 1 || !reflect.DeepEqual(got[0], want) {
		t.Fatalf("rows = %#v, want %#v", got, want)
	}
	encoded, err := newStreamFields(columns).appendRow(nil, rows[0])
	expected, marshalErr := json.Marshal(want)
	if err != nil || marshalErr != nil || string(encoded) != "["+string(expected) {
		t.Fatalf("stream row = %s, error = %v; want [%s", encoded, err, expected)
	}
	if _, err := newStreamFields([]string{"VALUE"}).appendRow(nil, tinysql.Row{"value": math.NaN()}); err == nil {
		t.Fatal("expected NaN encoding error")
	}
	if got := resultRowsToJS(columns, nil); len(got) != 0 || got == nil {
		t.Fatalf("empty result rows = %#v", got)
	}
}

func TestResultLimitsUseNormalizedColumns(t *testing.T) {
	result := &tinysql.ResultSet{
		Cols: []string{"Name"},
		Rows: []tinysql.Row{{"name": "A & B"}, {"name": "C"}},
	}
	limited, info, err := limitResultForBrowser(result)
	if err != nil || limited != result || info.Truncated || info.RowsRetained != 2 {
		t.Fatalf("result = %#v, info = %#v, error = %v", limited, info, err)
	}
	first, _ := json.Marshal(map[string]interface{}{"Name": "A & B"})
	second, _ := json.Marshal(map[string]interface{}{"Name": "C"})
	if expected := int64(len(first) + len(second) + 2); info.ResultBytes != expected {
		t.Fatalf("result bytes = %d, want %d", info.ResultBytes, expected)
	}

	result.Rows = make([]tinysql.Row, streamPreviewMaxRows+1)
	limited, info, err = limitResultForBrowser(result)
	if err != nil || !info.Truncated || info.Reason != "row" || len(limited.Rows) != streamPreviewMaxRows || info.RowsProduced != streamPreviewMaxRows+1 {
		t.Fatalf("row cap: info = %#v, error = %v", info, err)
	}
	result.Rows = []tinysql.Row{{"name": strings.Repeat("a", streamPreviewMaxBytes)}}
	limited, info, err = limitResultForBrowser(result)
	if err != nil || !info.Truncated || info.Reason != "size" || len(limited.Rows) != 0 || info.ResultBytes != 0 {
		t.Fatalf("byte cap: info = %#v, error = %v", info, err)
	}
}

var benchmarkConvertedRows []interface{}
var benchmarkStreamBytes int64

func benchmarkRows() ([]string, []tinysql.Row) {
	columns := make([]string, 20)
	rows := make([]tinysql.Row, 128)
	for i := range columns {
		columns[i] = fmt.Sprintf("COLUMN_%02d", i)
	}
	for i := range rows {
		row := make(tinysql.Row, len(columns))
		for j := range columns {
			row[fmt.Sprintf("column_%02d", j)] = i + j
		}
		rows[i] = row
	}
	return columns, rows
}

// legacyResultRow reproduces the per-cell lookup used before precomputing
// lowercase keys, so the benchmark also measures lowercase column names.
func legacyResultRow(columns []string, row tinysql.Row) map[string]interface{} {
	out := make(map[string]interface{}, len(columns))
	for _, col := range columns {
		val, ok := tinysql.GetVal(row, col)
		if !ok || val == nil {
			out[col] = nil
			continue
		}
		switch v := val.(type) {
		case string, int, int32, int64, float32, float64, bool:
			out[col] = v
		default:
			out[col] = fmt.Sprintf("%v", v)
		}
	}
	return out
}

func BenchmarkResultConversion(b *testing.B) {
	columns, rows := benchmarkRows()
	for _, casing := range []string{"upper", "lower"} {
		cols := append([]string(nil), columns...)
		if casing == "lower" {
			for i := range cols {
				cols[i] = strings.ToLower(cols[i])
			}
		}
		b.Run(casing, func(b *testing.B) {
			for _, mode := range []string{"legacy_page", "page", "legacy_stream", "stream"} {
				b.Run(mode, func(b *testing.B) {
					fields := newStreamFields(cols)
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						switch mode {
						case "legacy_page":
							converted := make([]interface{}, 0, len(rows))
							for _, row := range rows {
								converted = append(converted, legacyResultRow(cols, row))
							}
							benchmarkConvertedRows = converted
						case "page":
							benchmarkConvertedRows = resultRowsToJS(cols, rows)
						case "legacy_stream":
							var size int64
							for _, row := range rows {
								encoded, err := json.Marshal(legacyResultRow(cols, row))
								if err != nil {
									b.Fatal(err)
								}
								size += int64(len(encoded) + 1)
							}
							benchmarkStreamBytes = size
						case "stream":
							var batch []byte
							for _, row := range rows {
								var err error
								batch, err = fields.appendRow(batch, row)
								if err != nil {
									b.Fatal(err)
								}
							}
							benchmarkStreamBytes = int64(len(batch))
						}
					}
				})
			}
		})
	}
}

func BenchmarkBrowserExport(b *testing.B) {
	columns, rows := benchmarkRows()
	previous := lastResult
	b.Cleanup(func() { lastResult = previous })
	lastResult = &tinysql.ResultSet{Cols: columns, Rows: rows}
	for _, format := range []string{"csv", "json", "xml"} {
		b.Run(format, func(b *testing.B) {
			args := []js.Value{js.ValueOf(format)}
			b.ReportAllocs()
			for b.Loop() {
				if response := exportResultsRequest(js.Undefined(), args).(map[string]any); response["success"] != true {
					b.Fatal(response["error"])
				}
			}
		})
	}
}

func TestStreamBatchMatchesPageJSON(t *testing.T) {
	cols := []string{"<A>", "b", "B", "b", "Ü\"\n", "nil", "x", "missing"}
	rows := []tinysql.Row{
		{"<a>": "a\xffb", "b": int32(-5), "ü\"\n": "<>&", "x": float32(0.1)},
		{"<a>": false, "b": math.MaxInt64, "ü\"\n": []byte{2, 4}, "x": 1.5e-14},
		{"<a>": true, "b": -2, "x": int64(math.MinInt64)},
	}
	for _, columns := range [][]string{cols, nil} {
		fields := newStreamFields(columns)
		var data []byte
		for i, row := range rows {
			before := len(data)
			var err error
			data, err = fields.appendRow(data, row)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(resultRowsToJS(columns, rows[i:i+1])[0])
			if err != nil || len(data)-before != len(encoded)+1 {
				t.Fatalf("row %d: size = %d, want %d, err = %v", i, len(data)-before, len(encoded)+1, err)
			}
		}
		want, err := json.Marshal(resultRowsToJS(columns, rows))
		if err != nil || string(data)+"]" != string(want) {
			t.Fatalf("batch = %s], want %s, err = %v", data, want, err)
		}
	}
}

func TestBrowserExportValues(t *testing.T) {
	previous := lastResult
	t.Cleanup(func() { lastResult = previous })
	lastResult = &tinysql.ResultSet{Cols: []string{"ID", "A B", "Blob"}, Rows: []tinysql.Row{
		{"id": 1, "a b": "<&>,", "blob": []byte{1, 2}},
		{"id": int64(2), "a b": nil},
	}}
	wantJSON, err := json.MarshalIndent([]map[string]any{
		{"ID": 1, "A B": "<&>,", "Blob": []byte{1, 2}},
		{"ID": 2, "A B": nil, "Blob": nil},
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	for format, want := range map[string]string{
		"csv":  "ID,A B,Blob\n1,\"<&>,\",[1 2]\n2,,\n",
		"json": string(wantJSON) + "\n",
		"xml": `<?xml version="1.0" encoding="UTF-8"?>
<rows>
  <row>
    <ID>1</ID>
    <A_B>&lt;&amp;&gt;,</A_B>
    <Blob>[1 2]</Blob>
  </row>
  <row>
    <ID>2</ID>
    <A_B></A_B>
    <Blob></Blob>
  </row>
</rows>
`,
	} {
		out := exportResultsRequest(js.Undefined(), []js.Value{js.ValueOf(format)}).(map[string]any)
		if out["data"] != want {
			t.Errorf("%s export = %#v, want %q", format, out, want)
		}
	}
	lastResult.Rows[1]["id"] = math.Inf(1)
	if out := exportResultsRequest(js.Undefined(), []js.Value{js.ValueOf("json")}).(map[string]any); out["success"] != false {
		t.Fatalf("invalid JSON export = %#v", out)
	}
}
