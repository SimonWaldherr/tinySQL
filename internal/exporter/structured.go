package exporter

import (
	"bytes"
	"encoding/json"
	"io"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
	"github.com/SimonWaldherr/tinySQL/internal/structured"
)

// ExportYAML writes a YAML sequence of mappings.
func ExportYAML(w io.Writer, rs *engine.ResultSet) error {
	return exportMappings(w, rs, nil, structured.WriteYAML)
}

// ExportTOML writes an array of tables named rows.
func ExportTOML(w io.Writer, rs *engine.ResultSet) error {
	return exportMappings(w, rs, nil, structured.WriteTOML)
}

// ExportYAMLStream consumes the stream without taking ownership of it.
func ExportYAMLStream(w io.Writer, stream *engine.ResultStream) error {
	return exportMappings(w, nil, stream, structured.WriteYAML)
}

// ExportTOMLStream consumes the stream without taking ownership of it.
func ExportTOMLStream(w io.Writer, stream *engine.ResultStream) error {
	return exportMappings(w, nil, stream, structured.WriteTOML)
}

// Each block starts at a sequence item or a [[rows]] header, so adjacent
// blocks form one document. Return the first streamed row immediately, then
// amortize encoder setup over small blocks. Only the reusable maps survive.
func exportMappings(w io.Writer, rs *engine.ResultSet, stream *engine.ResultStream, write func(io.Writer, []map[string]any, int) error) error {
	var cols []string
	if stream != nil {
		cols = stream.Columns()
	} else {
		cols = rs.Cols
	}
	keys := resultColumnKeys(cols)
	var rows [128]map[string]any
	n, total := 0, 0
	appendRow := func(row engine.Row) error {
		if rows[n] == nil {
			rows[n] = make(map[string]any, len(keys))
		}
		for j, k := range keys {
			rows[n][cols[j]] = row[k]
		}
		n++
		total++
		if n == len(rows) || (stream != nil && total == 1) {
			err := write(w, rows[:n], total-n)
			n = 0
			return err
		}
		return nil
	}
	if stream != nil {
		for stream.Next() {
			row := stream.Row()
			err := appendRow(row)
			stream.ReleaseRow(row)
			if err != nil {
				return err
			}
		}
		if err := stream.Err(); err != nil {
			return err
		}
	} else {
		for _, row := range rs.Rows {
			if err := appendRow(row); err != nil {
				return err
			}
		}
	}
	if n == 0 && total != 0 {
		return nil
	}
	return write(w, rows[:n], total-n)
}

// ExportNDJSONStream writes complete records as soon as they are available.
func ExportNDJSONStream(w io.Writer, stream *engine.ResultStream, opts Options) error {
	enc := json.NewEncoder(w)
	cols := stream.Columns()
	keys := resultColumnKeys(cols)
	values := make(map[string]any, len(cols))
	for stream.Next() {
		row := stream.Row()
		fillJSONRowMap(values, row, cols, keys, opts)
		stream.ReleaseRow(row)
		if err := enc.Encode(values); err != nil {
			return err
		}
	}
	return stream.Err()
}

// ExportJSONStream writes one JSON array. Reuse the encoder and its row
// buffer so indentation does not require a separate allocation per row.
func ExportJSONStream(w io.Writer, stream *engine.ResultStream, opts Options) error {
	if _, err := io.WriteString(w, "["); err != nil {
		return err
	}
	cols := stream.Columns()
	keys := resultColumnKeys(cols)
	values := make(map[string]any, len(cols))
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	if opts.PrettyJSON {
		enc.SetIndent("  ", "  ")
	}
	written := false
	for stream.Next() {
		row := stream.Row()
		fillJSONRowMap(values, row, cols, keys, opts)
		stream.ReleaseRow(row)
		buf.Reset()
		if written {
			buf.WriteByte(',')
		}
		if opts.PrettyJSON {
			buf.WriteString("\n  ")
		}
		if err := enc.Encode(values); err != nil {
			return err
		}
		buf.Truncate(buf.Len() - 1) // Drop Encoder.Encode's line terminator.
		if _, err := buf.WriteTo(w); err != nil {
			return err
		}
		written = true
	}
	if err := stream.Err(); err != nil {
		return err
	}
	end := "]\n"
	if opts.PrettyJSON && written {
		end = "\n]\n"
	}
	_, err := io.WriteString(w, end)
	return err
}
