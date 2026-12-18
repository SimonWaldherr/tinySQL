package exporter

import (
	"fmt"
	"io"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

// ExportBSON writes one length-prefixed document per row in result column order.
func ExportBSON(w io.Writer, rs *engine.ResultSet, _ Options) error {
	enc := newBSONWriter(w, rs.Cols)
	for _, row := range rs.Rows {
		if err := enc.write(row); err != nil {
			return err
		}
	}
	return nil
}

// ExportBSONStream consumes the stream without taking ownership of it.
func ExportBSONStream(w io.Writer, stream *engine.ResultStream) error {
	enc := newBSONWriter(w, stream.Columns())
	for stream.Next() {
		row := stream.Row()
		err := enc.write(row)
		stream.ReleaseRow(row)
		if err != nil {
			return err
		}
	}
	return stream.Err()
}

type bsonWriter struct {
	w      io.Writer
	keys   []string
	cols   []string
	values []any
	buf    []byte
	index  int
}

func newBSONWriter(w io.Writer, cols []string) *bsonWriter {
	return &bsonWriter{w: w, keys: resultColumnKeys(cols), cols: cols, values: make([]any, len(cols))}
}

func (enc *bsonWriter) write(row engine.Row) error {
	enc.index++
	for i, k := range enc.keys {
		enc.values[i] = row[k]
	}
	data, err := bson.Encode(enc.buf[:0], enc.cols, enc.values)
	enc.buf = data
	if err != nil {
		return fmt.Errorf("encode BSON row %d: %w", enc.index, err)
	}
	n, err := enc.w.Write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}
