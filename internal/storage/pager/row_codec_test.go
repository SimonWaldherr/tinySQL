package pager

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
)

func TestRowCodec_RoundTrip(t *testing.T) {
	tests := []struct {
		name string
		row  []any
	}{
		{"nil-only", []any{nil, nil}},
		{"int-string-float", []any{float64(42), "hello", 3.14}},
		{"bool-values", []any{true, false}},
		{"empty-string", []any{""}},
		{"bytes", []any{[]byte{0xDE, 0xAD}}},
		{"empty-bytes", []any{[]byte{}}},
		{"large-int", []any{float64(math.MaxInt32)}},
		{"negative-float", []any{float64(-1.5)}},
		{"mixed", []any{float64(1), "two", 3.0, nil, true, []byte("bin")}},
		{"empty-row", []any{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded := MarshalRow(tt.row, nil)
			decoded, err := UnmarshalRow(encoded)
			if err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if len(decoded) != len(tt.row) {
				t.Fatalf("length mismatch: got %d, want %d", len(decoded), len(tt.row))
			}
			for i := range tt.row {
				got := decoded[i]
				want := tt.row[i]
				switch w := want.(type) {
				case nil:
					if got != nil {
						t.Errorf("[%d] got %v, want nil", i, got)
					}
				case bool:
					if g, ok := got.(bool); !ok || g != w {
						t.Errorf("[%d] got %v, want %v", i, got, want)
					}
				case float64:
					if g, ok := got.(float64); !ok || g != w {
						t.Errorf("[%d] got %v, want %v", i, got, want)
					}
				case string:
					if g, ok := got.(string); !ok || g != w {
						t.Errorf("[%d] got %q, want %q", i, got, want)
					}
				case []byte:
					g, ok := got.([]byte)
					if !ok || !bytes.Equal(g, w) {
						t.Errorf("[%d] got %v, want %v", i, got, want)
					}
				}
			}
		})
	}
}

func TestRowCodecRejectsTrailingAndOversizeValues(t *testing.T) {
	valid := MarshalRow([]any{[]byte("tile")}, nil)
	if _, err := UnmarshalRow(append(valid, 0xff)); err == nil {
		t.Fatal("trailing row data unexpectedly accepted")
	}
	// One BLOB column with the long-byte tag and a corrupt 64 MiB+1 length.
	corrupt := []byte{1, 0, tagLongBytes, 1, 0, 0, 4}
	if _, err := UnmarshalRow(corrupt); err == nil {
		t.Fatal("oversize BLOB length unexpectedly accepted")
	}
}

func TestRowCodec_VectorRoundTrip(t *testing.T) {
	vec := make([]float64, 384)
	for i := range vec {
		vec[i] = math.Sin(float64(i)) * 1e3
	}
	row := []any{float64(7), "doc-1", vec, []float64{}, nil}
	decoded, err := UnmarshalRow(MarshalRow(row, nil))
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	got, ok := decoded[2].([]float64)
	if !ok {
		t.Fatalf("expected []float64, got %T", decoded[2])
	}
	if len(got) != len(vec) {
		t.Fatalf("length mismatch: got %d, want %d", len(got), len(vec))
	}
	for i := range vec {
		if got[i] != vec[i] {
			t.Fatalf("[%d] got %v, want %v (must be bit-exact)", i, got[i], vec[i])
		}
	}
	if empty, ok := decoded[3].([]float64); !ok || len(empty) != 0 {
		t.Fatalf("empty vector round-trip failed: %#v", decoded[3])
	}
}

func TestRowCodec_LongStringAndBytes(t *testing.T) {
	long := string(make([]byte, 70000))
	longBytes := make([]byte, 70000)
	longBytes[69999] = 0xAB
	row := []any{long, longBytes}
	decoded, err := UnmarshalRow(MarshalRow(row, nil))
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if s, ok := decoded[0].(string); !ok || len(s) != 70000 {
		t.Fatalf("long string round-trip failed: %T len=%d", decoded[0], len(decoded[0].(string)))
	}
	b, ok := decoded[1].([]byte)
	if !ok || len(b) != 70000 || b[69999] != 0xAB {
		t.Fatalf("long bytes round-trip failed")
	}
}

func TestUnmarshalRowIntoExactIntegers(t *testing.T) {
	const large = int64(1<<53 + 1)
	encoded := MarshalRow([]any{large, 1.25}, nil)
	var scratch [2]any
	got, err := unmarshalRowInto(encoded, true, scratch[:0], true)
	if err != nil {
		t.Fatal(err)
	}
	if got[0] != large || got[1] != 1.25 {
		t.Fatalf("decoded row %v, want exact integer %d and REAL 1.25", got, large)
	}
}

func TestCompactRowIntegerBoundaries(t *testing.T) {
	want := []byte{2, 0, 0x0a, 0x01, 0x0a, 0x80, 0x01}
	if got := marshalRow([]any{int(-1), int64(64)}, nil, true); !bytes.Equal(got, want) {
		t.Fatalf("compact row wire bytes %x, want %x", got, want)
	}
	tests := []struct {
		value int64
		bytes int
	}{
		{math.MinInt64, 8}, {-1<<48 - 1, 8}, {-1 << 48, 7},
		{-8193, 3}, {-8192, 2}, {-65, 2}, {-64, 1}, {-1, 1},
		{0, 1}, {63, 1}, {64, 2}, {8191, 2}, {8192, 3},
		{1<<48 - 1, 7}, {1 << 48, 8}, {math.MaxInt64, 8},
	}
	for _, tt := range tests {
		row := []any{tt.value}
		legacy := binary.LittleEndian.AppendUint64([]byte{1, 0, tagInt64}, uint64(tt.value))
		if got := MarshalRow(row, nil); !bytes.Equal(got, legacy) {
			t.Fatalf("legacy integer %d has bytes %x, want %x", tt.value, got, legacy)
		}
		compact := marshalRow(row, nil, true)
		tag := tagCompactInt
		if tt.bytes == 8 {
			tag = tagInt64
		}
		if len(compact) != 3+tt.bytes || compact[2] != tag {
			t.Fatalf("integer %d has bytes %x, want tag %02x and %d payload bytes", tt.value, compact, tag, tt.bytes)
		}
		for _, data := range [][]byte{legacy, compact} {
			exact, err := unmarshalRowInto(data, true, nil, true)
			if err != nil || exact[0] != tt.value {
				t.Fatalf("decode exact %d: %v, %v", tt.value, exact, err)
			}
			decoded, err := UnmarshalRow(data)
			if err != nil || decoded[0] != float64(tt.value) {
				t.Fatalf("decode legacy number %d: %v, %v", tt.value, decoded, err)
			}
			column, err := UnmarshalRowColumn(data, 0)
			if err != nil || column != float64(tt.value) {
				t.Fatalf("decode column %d: %v, %v", tt.value, column, err)
			}
			exactColumn, err := unmarshalRowColumnValue(data, 0, true, true)
			if err != nil || exactColumn != tt.value {
				t.Fatalf("decode exact column %d: %v, %v", tt.value, exactColumn, err)
			}
		}
	}
}

func TestCompactRowIntegerPrefix(t *testing.T) {
	encoded := marshalRow([]any{int(8), int64(math.MaxInt64), float64(-3), []byte("tile")}, nil, true)
	var integers [3]int64
	payload, err := DecodeIntegerPrefixPayload(encoded, integers[:], false)
	if err != nil || integers != [3]int64{8, math.MaxInt64, -3} || string(payload) != "tile" {
		t.Fatalf("decode integer prefix: %v, %q, %v", integers, payload, err)
	}
	payload, err = unmarshalRowBytesColumn(encoded, 3, true)
	if err != nil || string(payload) != "tile" {
		t.Fatalf("decode BLOB after integers: %q, %v", payload, err)
	}
	partial, err := UnmarshalRowColumn(encoded, 3)
	if err != nil || !bytes.Equal(partial.([]byte), []byte("tile")) {
		t.Fatalf("decode column after integers: %v, %v", partial, err)
	}
}

func TestCompactRowRejectsIncompleteOrOverlongInteger(t *testing.T) {
	header := []byte{2, 0, tagCompactInt}
	for _, payload := range [][]byte{
		nil,
		{0x80},
		{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 1, tagBytes, 0, 0},
	} {
		data := append(bytes.Clone(header), payload...)
		if _, err := UnmarshalRow(data); err == nil {
			t.Errorf("full row accepted malformed compact integer %x", data)
		}
		if _, err := UnmarshalRowColumn(data, 0); err == nil {
			t.Errorf("single column accepted malformed compact integer %x", data)
		}
		if _, err := unmarshalRowBytesColumn(data, 1, false); err == nil {
			t.Errorf("BLOB column accepted malformed compact integer %x", data)
		}
		var integer [1]int64
		if _, err := DecodeIntegerPrefixPayload(data, integer[:], false); err == nil {
			t.Errorf("integer prefix accepted malformed compact integer %x", data)
		}
	}
}

func TestUnmarshalRowColumn(t *testing.T) {
	longText := string(bytes.Repeat([]byte("x"), 70_000))
	longBytes := bytes.Repeat([]byte{0xAB}, 70_000)
	row := []any{int64(42), "tile-id", []byte{1, 2, 3}, true, []float64{1.5, 2.5}, longText, longBytes, nil}
	encoded := MarshalRow(row, nil)
	for column := range row {
		got, err := UnmarshalRowColumn(encoded, column)
		if err != nil {
			t.Fatalf("column %d: %v", column, err)
		}
		want := row[column]
		switch expected := want.(type) {
		case int64:
			if got != float64(expected) {
				t.Fatalf("column %d = %#v, want %v", column, got, expected)
			}
		case []byte:
			if value, ok := got.([]byte); !ok || !bytes.Equal(value, expected) {
				t.Fatalf("column %d = %T, want matching []byte", column, got)
			}
		case []float64:
			value, ok := got.([]float64)
			if !ok || len(value) != len(expected) {
				t.Fatalf("column %d = %#v, want %#v", column, got, expected)
			}
			for i := range expected {
				if value[i] != expected[i] {
					t.Fatalf("column %d vector differs at %d", column, i)
				}
			}
		default:
			if got != want {
				t.Fatalf("column %d = %#v, want %#v", column, got, want)
			}
		}
	}
	if _, err := UnmarshalRowColumn(encoded, -1); err == nil {
		t.Fatal("negative column unexpectedly accepted")
	}
	if _, err := UnmarshalRowColumn(encoded, len(row)); err == nil {
		t.Fatal("out-of-range column unexpectedly accepted")
	}
	corrupt := MarshalRow([]any{"ok", []byte("bad")}, nil)
	corrupt[len(corrupt)-1] = 0
	corrupt = corrupt[:len(corrupt)-1]
	if _, err := UnmarshalRowColumn(corrupt, 1); err == nil {
		t.Fatal("truncated requested column unexpectedly accepted")
	}
}

func TestUnmarshalOwnedRowColumnCanAliasOwnedBlob(t *testing.T) {
	encoded := MarshalRow([]any{float64(1), []byte("tile")}, nil)
	value, err := unmarshalOwnedRowColumn(encoded, 1)
	if err != nil {
		t.Fatal(err)
	}
	blob, ok := value.([]byte)
	if !ok || !bytes.Equal(blob, []byte("tile")) {
		t.Fatalf("owned column = %T %q", value, blob)
	}
	blob[0] = 'T'
	decoded, err := UnmarshalRowColumn(encoded, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(decoded.([]byte)); got != "Tile" {
		t.Fatalf("owned BLOB did not alias transferred row: %q", got)
	}
}

func TestUnmarshalRowBytesColumn(t *testing.T) {
	short := []byte("tile")
	long := bytes.Repeat([]byte{0xAB}, 70_000)
	encoded := MarshalRow([]any{float64(1), "tile-id", short, long}, nil)
	for _, column := range []int{2, 3} {
		got, err := unmarshalRowBytesColumn(encoded, column, true)
		if err != nil {
			t.Fatalf("column %d: %v", column, err)
		}
		want := short
		if column == 3 {
			want = long
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("column %d = %d bytes, want matching payload", column, len(got))
		}
		got[0] ^= 0xff
		if bytes.Equal(got, want) {
			t.Fatalf("column %d was not copied from pinned memory", column)
		}
	}
	if _, err := unmarshalRowBytesColumn(encoded, 1, true); err == nil {
		t.Fatal("string column unexpectedly decoded as bytes")
	}
}

func TestRowColumnPayloadText(t *testing.T) {
	short := "a\x00ä"
	long := string(bytes.Repeat([]byte{0xff, 0}, 33_000))
	encoded := MarshalRow([]any{int64(42), short, []byte("blob"), long}, nil)
	for _, tt := range []struct {
		column int
		want   string
	}{{1, short}, {3, long}} {
		got, err := rowColumnPayload(encoded, tt.column, tagString, tagLongString)
		if err != nil || string(got) != tt.want || cap(got) != len(got) {
			t.Fatalf("column %d: size=%d capacity=%d error=%v", tt.column, len(got), cap(got), err)
		}
	}
	if _, err := rowColumnPayload(encoded, 2, tagString, tagLongString); err == nil {
		t.Fatal("BLOB accepted as text")
	}
	if _, err := rowColumnPayload(encoded[:len(encoded)-1], 3, tagString, tagLongString); err == nil {
		t.Fatal("truncated text accepted")
	}
}

func TestDecodeIntegerPrefixPayload(t *testing.T) {
	var coordinates [3]int64
	want := [3]int64{8, 2, 1 << 29}
	encoded := MarshalRow([]any{int64(8), float64(2), int64(1 << 29), "image\x00ä"}, nil)
	text, err := DecodeIntegerPrefixPayload(encoded, coordinates[:], true)
	if err != nil || coordinates != want || string(text) != "image\x00ä" {
		t.Fatalf("coordinates=%v text=%q error=%v", coordinates, text, err)
	}
	invalid := [][]byte{
		MarshalRow([]any{8, 2.5, 0, "image"}, nil),
		MarshalRow([]any{8, 0x1p63, 0, "image"}, nil),
		MarshalRow([]any{8, 2, 0, []byte("image")}, nil),
		MarshalRow([]any{8, 2, 0, "image", "extra column"}, nil),
		encoded[:len(encoded)-1],
		append(bytes.Clone(encoded), 0),
	}
	for i, data := range invalid {
		if _, err := DecodeIntegerPrefixPayload(data, coordinates[:], true); err == nil {
			t.Errorf("malformed row %d accepted", i)
		}
	}
}

func TestDecodeTextBlobKey(t *testing.T) {
	const id = "shared\x00ä"
	encoded := MarshalRow([]any{id, bytes.Repeat([]byte{0xac}, 66_000)}, nil)
	key, err := DecodeTextBlobKey(encoded)
	if err != nil || string(key) != id {
		t.Fatalf("key=%q error=%v", key, err)
	}
	for i, malformed := range [][]byte{
		MarshalRow([]any{id, "not a BLOB"}, nil),
		MarshalRow([]any{[]byte(id), []byte{}}, nil),
		encoded[:len(encoded)-1],
		append(bytes.Clone(encoded), 0),
	} {
		if _, err := DecodeTextBlobKey(malformed); err == nil {
			t.Errorf("malformed image row %d accepted", i)
		}
	}
}

func TestUnmarshalOwnedRowCanAliasOwnedBlobs(t *testing.T) {
	encoded := MarshalRow([]any{[]byte("short"), bytes.Repeat([]byte("L"), 70_000)}, nil)
	row, err := unmarshalRow(encoded, false)
	if err != nil {
		t.Fatal(err)
	}
	row[0].([]byte)[0] = 'S'
	row[1].([]byte)[0] = 'X'
	decoded, err := UnmarshalRow(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if string(decoded[0].([]byte)) != "Short" || decoded[1].([]byte)[0] != 'X' {
		t.Fatal("owned row BLOBs did not alias transferred row data")
	}
}

func BenchmarkMarshalRowVector(b *testing.B) {
	vec := make([]float64, 768)
	for i := range vec {
		vec[i] = float64(i) * 0.001
	}
	row := []any{float64(1), "doc", vec}
	var buf []byte
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		buf = MarshalRow(row, buf)
	}
}

func BenchmarkUnmarshalTileBlobColumn(b *testing.B) {
	encoded := MarshalRow([]any{float64(14), float64(8624), float64(5462), bytes.Repeat([]byte{0x7F}, 8<<10)}, nil)
	b.Run("generic", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			value, err := UnmarshalRowColumn(encoded, 3)
			if err != nil || len(value.([]byte)) != 8<<10 {
				b.Fatal(err)
			}
		}
	})
	b.Run("bytes", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			value, err := unmarshalRowBytesColumn(encoded, 3, true)
			if err != nil || len(value) != 8<<10 {
				b.Fatal(err)
			}
		}
	})
}

func TestRowCodec_BufferReuse(t *testing.T) {
	row := []any{float64(1), "test", 2.5}
	buf := MarshalRow(row, nil)
	// Reuse the buffer.
	buf2 := MarshalRow(row, buf)
	if &buf[0] != &buf2[0] || len(buf) != len(buf2) {
		t.Fatalf("expected MarshalRow to reuse the supplied buffer")
	}
	decoded, err := UnmarshalRow(buf2)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 3 {
		t.Fatalf("expected 3 columns, got %d", len(decoded))
	}
}

func BenchmarkMarshalRow(b *testing.B) {
	row := []any{float64(42), "user_12345", 98.7}
	var buf []byte
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		buf = MarshalRow(row, buf)
	}
}

func BenchmarkUnmarshalRow(b *testing.B) {
	row := []any{float64(42), "user_12345", 98.7}
	data := MarshalRow(row, nil)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = UnmarshalRow(data)
	}
}

func BenchmarkUnmarshalRowColumn(b *testing.B) {
	row := []any{float64(42), "user_12345", 98.7, []byte("tile")}
	data := MarshalRow(row, nil)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = UnmarshalRowColumn(data, 3)
	}
}
