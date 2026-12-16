package exporter

import (
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

func benchmarkResultSet(rows int) *engine.ResultSet {
	rs := &engine.ResultSet{
		Cols: []string{"id", "name", "active", "score"},
		Rows: make([]engine.Row, rows),
	}
	for i := range rs.Rows {
		rs.Rows[i] = engine.Row{
			"id":     i,
			"name":   fmt.Sprintf("row-%d", i),
			"active": i%2 == 0,
			"score":  float64(i) / 10,
		}
	}
	return rs
}

func BenchmarkStreamingExports(b *testing.B) {
	rs := benchmarkResultSet(1000)
	benchmarks := []struct {
		name string
		fn   func(io.Writer, *engine.ResultSet, Options) error
	}{
		{name: "csv", fn: ExportCSV},
		{name: "tsv", fn: func(w io.Writer, rs *engine.ResultSet, opts Options) error {
			opts.CSVDelimiter = '\t'
			return ExportCSV(w, rs, opts)
		}},
		{name: "json", fn: ExportJSON},
		{name: "ndjson", fn: ExportNDJSON},
		{name: "xml", fn: func(w io.Writer, rs *engine.ResultSet, _ Options) error { return ExportXML(w, rs) }},
		{name: "sql", fn: func(w io.Writer, rs *engine.ResultSet, _ Options) error { return ExportSQL(w, rs, "items") }},
		{name: "gob", fn: func(w io.Writer, rs *engine.ResultSet, _ Options) error { return ExportGOB(w, rs) }},
		{name: "xlsx", fn: ExportXLSX},
	}
	for _, benchmark := range benchmarks {
		b.Run(benchmark.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if err := benchmark.fn(io.Discard, rs, Options{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkCSVTextFields(b *testing.B) {
	for _, width := range []int{32, 256, 4096} {
		b.Run(fmt.Sprintf("bytes=%d", width), func(b *testing.B) {
			rs := benchmarkResultSet(1000)
			body := strings.Repeat("x", width-8)
			for i, row := range rs.Rows {
				if i%10 == 0 {
					row["name"] = fmt.Sprintf("%s,%06d\"", body, i)
				} else {
					row["name"] = fmt.Sprintf("%s-%07d", body, i)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := ExportCSV(io.Discard, rs, Options{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkBinaryExports(b *testing.B) {
	rs := benchmarkResultSet(1000)
	rs.Cols = append(rs.Cols, "payload")
	for i, row := range rs.Rows {
		payload := [128]byte{byte(i), byte(i >> 8)}
		row["payload"] = payload[:]
	}
	for _, tt := range []struct {
		name string
		fn   func(io.Writer, *engine.ResultSet, Options) error
		opts Options
	}{
		{name: "csv-base64", fn: ExportCSV},
		{name: "csv-hex", fn: ExportCSV, opts: Options{BinaryEncoding: "hex"}},
		{name: "json", fn: ExportJSON},
		{name: "ndjson", fn: ExportNDJSON},
	} {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := tt.fn(io.Discard, rs, tt.opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkAliasedExports(b *testing.B) {
	rs := benchmarkResultSet(1000)
	rs.Cols = []string{"ID", "Name", "Active", "Score", "Rank"}
	for i, row := range rs.Rows {
		row["id"] = int16(i)
		row["score"] = float32(i) / 10
		row["rank"] = uint32(i)
	}
	for _, tt := range []struct {
		name string
		fn   func(io.Writer, *engine.ResultSet) error
	}{
		{name: "sql", fn: func(w io.Writer, rs *engine.ResultSet) error { return ExportSQL(w, rs, "items") }},
		{name: "gob", fn: ExportGOB},
	} {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := tt.fn(io.Discard, rs); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkManifestFingerprint(b *testing.B) {
	rows := make([][]any, 1000)
	for i := range rows {
		rows[i] = []any{i, "row", float64(i) / 10, []byte{0xab, 0x27, 0xff}}
	}
	b.ReportAllocs()
	for b.Loop() {
		tableDataSHA256(rows)
	}
}

func BenchmarkGeometryExports(b *testing.B) {
	rs := benchmarkResultSet(1000)
	rs.Cols = append(rs.Cols, "Geometry")
	for i, row := range rs.Rows {
		x, y := i%100, i/100
		row["geometry"] = fmt.Sprintf(`{"type":"Polygon","coordinates":[[[%d,%d],[%d,%d],[%d,%d],[%d,%d],[%d,%d]]]}`,
			x, y, x+1, y, x+1, y+1, x, y+1, x, y)
	}
	for _, tt := range []struct {
		name string
		fn   func(io.Writer, *engine.ResultSet, Options) error
	}{
		{name: "geojson", fn: func(w io.Writer, rs *engine.ResultSet, opts Options) error {
			return ExportGeoJSON(w, rs, "Geometry", opts)
		}},
		{name: "topojson", fn: func(w io.Writer, rs *engine.ResultSet, opts Options) error {
			return ExportTopoJSON(w, rs, "Geometry", "", opts)
		}},
	} {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := tt.fn(io.Discard, rs, Options{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Compare both implementations on identical data and encoder semantics.
func BenchmarkJSONExportEncoding(b *testing.B) {
	rs := benchmarkResultSet(1000)
	for _, pretty := range []bool{false, true} {
		for _, tc := range []struct {
			name string
			run  func(io.Writer, *engine.ResultSet, Options) error
		}{
			{"legacy", exportJSONLegacy}, {"stream", ExportJSON},
		} {
			b.Run(fmt.Sprintf("pretty=%t/%s", pretty, tc.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if err := tc.run(io.Discard, rs, Options{PrettyJSON: pretty}); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkSQLMediaBlob(b *testing.B) {
	for _, size := range []int{1 << 20, 8 << 20} {
		b.Run(fmt.Sprintf("%dMiB", size>>20), func(b *testing.B) {
			data := make([]byte, size)
			for i := range data {
				data[i] = byte(i)
			}
			rs := &engine.ResultSet{Cols: []string{"id", "content"}, Rows: []engine.Row{{"id": 1, "content": data}}}
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if err := ExportSQL(io.Discard, rs, "media"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkManifestLargeCells(b *testing.B) {
	rows := [][]any{{strings.Repeat("x", 1<<20), make([]byte, 1<<20)}}
	b.ReportAllocs()
	for b.Loop() {
		tableDataSHA256(rows)
	}
}
