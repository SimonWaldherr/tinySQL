package exporter

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"io"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
)

type textWriter interface {
	io.Writer
	io.StringWriter
	io.ByteWriter
}

// textFields formats cells directly into a buffered XML or delimited
// stream. The scratch space belongs to one export, even for large BLOBs.
type textFields struct {
	delimiter byte // zero selects XML
	hex       bool
	buf       [1024]byte
}

func (f *textFields) write(out textWriter, v any) error {
	if typed, ok := v.(bson.Value); ok {
		v = typed.SQLValue()
	}
	b := f.buf[:0]
	switch t := v.(type) {
	case nil:
		return nil
	case string:
		if f.delimiter != 0 {
			return writeCSVText(out, t, f.delimiter)
		}
		if plainXMLText(t) {
			_, err := out.WriteString(t)
			return err
		}
		return writeEscapedXML(out, t, b)
	case []byte:
		return writeBlob(out, t, b, f.hex)
	case time.Time:
		b = t.AppendFormat(b, time.RFC3339)
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		b = appendSQLLiteral(b, t)
	default:
		s := valueToString(v, "base64")
		if f.delimiter != 0 {
			return writeCSVText(out, s, f.delimiter)
		}
		return writeEscapedXML(out, s, b)
	}
	_, err := out.Write(b)
	return err
}

// For ordinary ASCII fields XML and XLSX can write the original string.
// Leave all Unicode, controls and entity escaping to encoding/xml.
func plainXMLText(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c >= 0x80 || c == '&' || c == '<' || c == '>' || c == '\'' || c == '"' {
			return false
		}
	}
	return true
}

func writeEscapedXML(out textWriter, s string, b []byte) error {
	// Do not split valid UTF-8 across calls to EscapeText. A malformed
	// continuation byte must still be escaped individually.
	for len(s) > cap(b) {
		n := cap(b)
		if !utf8.RuneStart(s[n]) {
			// A rune crossing the boundary starts in the last three bytes.
			n -= utf8.UTFMax - 1
			for n < cap(b) && !utf8.RuneStart(s[n]) {
				n++
			}
		}
		if err := xml.EscapeText(out, append(b, s[:n]...)); err != nil {
			return err
		}
		s = s[n:]
	}
	return xml.EscapeText(out, append(b, s...))
}

// Match encoding/csv's LF mode, including PostgreSQL's end marker.
func writeCSVText(out textWriter, s string, delimiter byte) error {
	first, _ := utf8.DecodeRuneInString(s)
	quote := s == `\.` || unicode.IsSpace(first)
	if len(s) < 64 {
		for i := 0; !quote && i < len(s); i++ {
			c := s[i]
			quote = c == delimiter || c == '"' || c == '\r' || c == '\n'
		}
	} else if !quote {
		// Use the runtime's optimized byte searches for long fields.
		quote = strings.IndexByte(s, delimiter) >= 0 ||
			strings.IndexByte(s, '"') >= 0 ||
			strings.IndexByte(s, '\r') >= 0 ||
			strings.IndexByte(s, '\n') >= 0
	}
	if !quote {
		_, err := out.WriteString(s)
		return err
	}
	if err := out.WriteByte('"'); err != nil {
		return err
	}
	for {
		part, rest, found := strings.Cut(s, "\"")
		if _, err := out.WriteString(part); err != nil {
			return err
		}
		if !found {
			return out.WriteByte('"')
		}
		if _, err := out.WriteString("\"\""); err != nil {
			return err
		}
		s = rest
	}
}

// Keep non-final base64 chunks divisible by three so padding only
// occurs at the end of the field.
func writeBlob(out textWriter, blob, scratch []byte, asHex bool) error {
	b := scratch[:0]
	size := cap(b) / 4 * 3
	prefix := "base64:"
	if asHex {
		size = cap(b) / 2
		prefix = "hex:"
	}
	if _, err := out.WriteString(prefix); err != nil {
		return err
	}
	for chunk := range slices.Chunk(blob, size) {
		var encoded []byte
		if asHex {
			encoded = hex.AppendEncode(b, chunk)
		} else {
			encoded = base64.StdEncoding.AppendEncode(b, chunk)
		}
		if _, err := out.Write(encoded); err != nil {
			return err
		}
	}
	return nil
}
