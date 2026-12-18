package exporter

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

func TestExportBSON(t *testing.T) {
	rs := &engine.ResultSet{Cols: []string{"ID", "payload"}, Rows: []engine.Row{{"id": int64(9007199254740993), "payload": []byte{0, 255}}, {"id": int64(2)}}}
	var buf bytes.Buffer
	if err := ExportBSON(&buf, rs, Options{}); err != nil {
		t.Fatal(err)
	}
	for i, row := range rs.Rows {
		n := int(binary.LittleEndian.Uint32(buf.Bytes()))
		doc := buf.Next(n)
		got := make(map[string]any)
		if err := bson.Decode(doc, got); err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 || got["ID"] != row["id"] || string(doc[5:8]) != "ID\x00" {
			t.Fatal(got)
		}
		if i == 0 && !bytes.Equal(got["payload"].([]byte), []byte{0, 255}) || i == 1 && got["payload"] != nil {
			t.Fatal(got)
		}
	}
	if err := ExportBSON(bsonShortWriter{}, rs, Options{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
}

type bsonShortWriter struct{}

func (bsonShortWriter) Write(data []byte) (int, error) { return len(data) - 1, nil }
