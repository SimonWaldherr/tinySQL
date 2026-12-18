package storage

import (
	"bufio"
	"bytes"
	"io"
	"reflect"
	"strconv"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
)

func TestSnapshotJSONRowsMatchesDiskConversion(t *testing.T) {
	cols := []diskColumn{{Type: TextType}, {Type: JsonType}, {Type: JsonType, StrictJSON: true}}
	rows := [][]any{
		{"label", `{"one":1}`, nil},
		{"binary", bson.NewBinary(0x80, []byte{0xff}), nil},
		{"object", map[string]any{"two": 2}, nil},
		{"strict", "text", "quoted"},
		{"ragged"}, nil,
	}
	want := diskRowsFromTable(cols, rows)
	got := snapshotJSONRows(cols, rows)
	for i := range rows {
		if len(got[i]) != len(want[i]) || len(got[i]) != 0 && !reflect.DeepEqual(got[i], want[i]) {
			t.Fatalf("row %d: %#v != %#v", i, got[i], want[i])
		}
	}
	rows[2][1].(map[string]any)["two"] = 3
	rows[0] = nil
	if got[0][0] != "label" || got[2][1] != `{"two":2}` {
		t.Fatalf("snapshot changed: %#v", got)
	}
	clear(got)
	if rows[1] == nil {
		t.Fatal("snapshot cleared source row directory")
	}
}

func TestGobSnapshotBorrowedIO(t *testing.T) {
	db := NewDB()
	defer db.Close()
	for i := range 5 {
		var dst bytes.Buffer
		writer := bufio.NewWriterSize(&dst, serializationBufferSize)
		if err := SaveToWriter(db, writer, i); err != nil {
			t.Fatal(err)
		}
		if writer.Buffered() != 0 {
			t.Fatal("writer not flushed")
		}
		if err := writer.WriteByte(42); err != nil {
			t.Fatal(err)
		}
		if err := writer.Flush(); err != nil {
			t.Fatal(err)
		}
		if dst.Bytes()[dst.Len()-1] != 42 {
			t.Fatal("caller lost its writer")
		}
		var extra int
		got, err := LoadFromReader(struct{ io.Reader }{bytes.NewReader(dst.Bytes()[:dst.Len()-1])}, &extra)
		if err != nil {
			t.Fatal(err)
		}
		got.Close()
		if extra != i {
			t.Fatalf("got %d want %d", extra, i)
		}
	}
}

func TestCompactGobLabelReuseWithNulls(t *testing.T) {
	rows := make([][]any, 1000)
	for i := range rows {
		rows[i] = make([]any, 1)
		if i%7 == 0 {
			continue
		}
		label := i % 8
		if i > 500 {
			label = i
		}
		rows[i][0] = "label" + strconv.Itoa(label)
	}
	var packer compactGobPacker
	got := compactGobBlockRoundTrip(t, packer.pack(rows, 1), 1)
	if !reflect.DeepEqual(got, rows) {
		t.Fatal("decoded labels or nulls changed")
	}
}
