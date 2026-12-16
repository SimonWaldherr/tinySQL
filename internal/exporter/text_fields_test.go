package exporter

import (
	"bytes"
	"encoding/csv"
	"encoding/gob"
	"encoding/xml"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

func TestDelimitedOutputMatchesCSVWriter(t *testing.T) {
	values := []any{
		nil, "", true, false, int64(-123), uint64(math.MaxUint64),
		float32(1.25), math.SmallestNonzeroFloat64, math.Inf(-1), math.NaN(),
		time.Date(2026, 1, 1, 1, 2, 3, 4, time.FixedZone("test", -3600)),
		" leading", "\u2002leading", "\r\n", "a,b\t;c|d", "a\"b\"\"", "\\.", "\\\\.", "\xff\xfe", "é日",
		[]byte{}, bytes.Repeat([]byte{1, 2, 3, 4}, 2049),
	}
	for _, suffix := range []string{"", ",\t;|", "\"", "\r", "\n"} {
		values = append(values, strings.Repeat("é", 80)+suffix)
	}
	rs := &engine.ResultSet{Cols: []string{"Col", "Tail"}}
	for _, v := range values {
		rs.Rows = append(rs.Rows, engine.Row{"col": v, "tail": "x"})
	}
	for _, sep := range []rune{',', '\t', ';', '|', '.', '日'} {
		for _, encoding := range []string{"base64", "HEX"} {
			for _, noHeader := range []bool{false, true} {
				var want, got bytes.Buffer
				writer := csv.NewWriter(&want)
				writer.Comma = sep
				if !noHeader {
					if err := writer.Write(rs.Cols); err != nil {
						t.Fatal(err)
					}
				}
				for _, v := range values {
					if err := writer.Write([]string{valueToString(v, encoding), "x"}); err != nil {
						t.Fatal(err)
					}
				}
				writer.Flush()
				if err := ExportCSV(&got, rs, Options{CSVDelimiter: sep, BinaryEncoding: encoding, CSVNoHeader: noHeader}); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got.Bytes(), want.Bytes()) {
					t.Fatalf("CSV differs for delimiter %q, encoding %q, no header %t", sep, encoding, noHeader)
				}
			}
		}
	}
}

func TestXMLFieldBoundaries(t *testing.T) {
	for _, v := range []any{
		strings.Repeat("a", 1019) + "🌍" + strings.Repeat("\x80", 10),
		strings.Repeat("a", 1023) + "🌍<&" + strings.Repeat("\x80", 2048),
		strings.Repeat("π\t\n🍎", 2000),
		bytes.Repeat([]byte{0xfe, 0xff}, 2049),
		math.SmallestNonzeroFloat64,
	} {
		var got, want bytes.Buffer
		if err := ExportXML(&got, &engine.ResultSet{Cols: []string{"v"}, Rows: []engine.Row{{"v": v}}}); err != nil {
			t.Fatal(err)
		}
		want.WriteString("<rows>\n  <row>\n    <v>")
		if err := xml.EscapeText(&want, []byte(valueToString(v, "base64"))); err != nil {
			t.Fatal(err)
		}
		want.WriteString("</v>\n  </row>\n</rows>")
		if !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Fatalf("XML differs for %T", v)
		}
	}
}

func TestGOBProjectionWithDuplicateAndExtraKeys(t *testing.T) {
	for _, cols := range [][]string{{"id"}, {"id", "id"}} {
		rs := &engine.ResultSet{Cols: cols, Rows: []engine.Row{{"id": 1}, {"id": 2, "extra": 3}, {"id": 4}}}
		var buf bytes.Buffer
		if err := ExportGOB(&buf, rs); err != nil {
			t.Fatal(err)
		}
		var got struct {
			Cols []string
			Rows []map[string]any
		}
		if err := gob.NewDecoder(&buf).Decode(&got); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got.Cols, cols) || !reflect.DeepEqual(got.Rows, []map[string]any{{"id": 1}, {"id": 2}, {"id": 4}}) || rs.Rows[1]["extra"] != 3 {
			t.Fatalf("GOB projection: %#v, source: %#v", got, rs)
		}
	}
}

func TestTextFieldWriteFailures(t *testing.T) {
	for _, value := range []any{strings.Repeat("a,b", 4096), make([]byte, 8193)} {
		rs := &engine.ResultSet{Cols: []string{"v"}, Rows: []engine.Row{{"v": value}}}
		if err := ExportCSV(&jsonExportLimitedWriter{remaining: 4100}, rs, Options{}); err != errJSONExportWrite {
			t.Fatalf("CSV write error = %v", err)
		}
		if err := ExportXML(&jsonExportLimitedWriter{remaining: 4100}, rs); err != errJSONExportWrite {
			t.Fatalf("XML write error = %v", err)
		}
	}
}
