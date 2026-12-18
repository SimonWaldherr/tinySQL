package main

import (
	"bytes"
	"encoding/binary"
	"testing"

	tsql "github.com/SimonWaldherr/tinySQL"
)

// These fixtures are independent of the tinySQL BSON encoder.
func bsonFieldDocument(tag byte, payload []byte) []byte {
	data := binary.LittleEndian.AppendUint32(nil, uint32(8+len(payload)))
	data = append(data, tag, 'v', 0)
	return append(append(data, payload...), 0)
}

func TestBSONSubtypeProjections(t *testing.T) {
	db := tsql.NewDB()
	defer db.Close()
	var raw, nested bytes.Buffer
	for i := range 256 {
		data := []byte{0, 255, byte(i)}
		if i == 2 {
			data = append([]byte{3, 0, 0, 0}, data...)
		}
		p := binary.LittleEndian.AppendUint32(nil, uint32(len(data)))
		p = append(p, byte(i))
		doc := bsonFieldDocument(5, append(p, data...))
		raw.Write(doc)
		nested.Write(bsonFieldDocument(3, doc))
	}
	for table, input := range map[string]*bytes.Buffer{"bins": &raw, "docs": &nested} {
		result, err := tsql.ImportBSON(t.Context(), db, "default", table, bytes.NewReader(input.Bytes()), &tsql.ImportOptions{SampleRecords: 1, BatchSize: 7})
		if err != nil || result.RowsInserted != 256 {
			t.Fatalf("%+v %v", result, err)
		}
	}
	for sql, want := range map[string]*bytes.Buffer{"SELECT * FROM bins": &raw, "SELECT v FROM docs": &nested, "SELECT JSON_EXTRACT(v, 'v') AS v FROM docs": &raw} {
		var out bytes.Buffer
		if _, err := execute(t.Context(), db, &Config{Tenant: "default", Mode: ModeBSON}, sql, &out); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(out.Bytes(), want.Bytes()) {
			t.Fatalf("%s: got %x want %x", sql, out.Bytes()[:min(out.Len(), 48)], want.Bytes()[:48])
		}
	}
}

func TestBSONSpecialProjections(t *testing.T) {
	db := tsql.NewDB()
	defer db.Close()
	oid := bsonFieldDocument(7, []byte("123456789012"))
	literal := []byte("313233343536373839303132")
	text := bsonFieldDocument(2, append(append([]byte{25, 0, 0, 0}, literal...), 0))
	var input bytes.Buffer
	input.Write(oid)
	input.Write(text)
	if _, err := tsql.ImportBSON(t.Context(), db, "default", "ids", &input, nil); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	sql := "SELECT v FROM ids WHERE v = '313233343536373839303132'"
	if _, err := execute(t.Context(), db, &Config{Tenant: "default", Mode: ModeBSON}, sql, &out); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), append(oid, text...)) {
		t.Fatalf("ObjectID and lookalike text: %x", out.Bytes())
	}
}
