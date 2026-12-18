package bson

import (
	"bytes"
	"encoding/hex"
	"testing"
)

// Construct fixtures directly from the wire grammar, independently of Encode.
func fixture(tag byte, p []byte) []byte {
	doc := le.AppendUint32(nil, uint32(8+len(p)))
	doc = append(doc, tag, 'v', 0)
	return append(append(doc, p...), 0)
}

func TestAllWireTypes(t *testing.T) {
	for typ, raw := range map[byte]string{
		1:   "010000000000f87f",                     // double
		2:   "020000006100",                         // string
		3:   "0500000000",                           // document
		4:   "0500000000",                           // array
		5:   "0100000080ff",                         // binary
		6:   "",                                     // undefined
		7:   "00112233445566778899aabb",             // ObjectID
		8:   "01",                                   // boolean
		9:   "ffffffffffffffff",                     // UTC datetime
		10:  "",                                     // null
		11:  "616200696d00",                         // regular expression
		12:  "02000000610000112233445566778899aabb", // DBPointer
		13:  "020000006100",                         // JavaScript
		14:  "020000006100",                         // symbol
		15:  "0f0000000200000061000500000000",       // JavaScript with scope
		16:  "feffffff",                             // int32
		17:  "01000000ffffffff",                     // timestamp
		18:  "0100000000000000",                     // int64
		19:  "01000000000000000000000000004030",     // Decimal128
		127: "",                                     // MaxKey
		255: "",                                     // MinKey
	} {
		p, err := hex.DecodeString(raw)
		if err != nil {
			t.Fatal(err)
		}
		input := fixture(typ, p)
		rec := map[string]any{}
		if err := Decode(input, rec); err != nil {
			t.Fatalf("type %x: %v", typ, err)
		}
		got, err := Encode(nil, []string{"v"}, []any{rec["v"]})
		if err != nil || !bytes.Equal(got, input) {
			t.Fatalf("type %x got %x want %x: %v", typ, got, input, err)
		}
		if typ == 19 && rec["v"].(Value).String() != "1" {
			t.Fatal(rec)
		}
	}
}

func TestInvalidWireValues(t *testing.T) {
	for _, v := range []Value{
		{5, "\x04\x00\x00\x00\x02\x01\x00\x00\x00"},
		{7, "short"},
		{8, "\x02"},
		{2, "\x02\x00\x00\x00\xff\x00"},
		{11, "a\x00b"},
		{3, "\x05\x00\x00\x00\x01"},
		{15, "\x05\x00\x00\x00\x00"},
		{0, ""},
		{99, ""},
	} {
		if Decode(fixture(v.Type, []byte(v.Raw)), map[string]any{}) == nil {
			t.Fatalf("accepted %x", v.Type)
		}
		if _, err := Encode(nil, []string{"v"}, []any{v}); err == nil {
			t.Fatalf("encoded %x", v.Type)
		}
	}
	if _, err := Encode(nil, []string{"a\x00b"}, []any{1}); err == nil {
		t.Fatal("accepted invalid field name")
	}
}

func TestLookupChecksEntireContainer(t *testing.T) {
	data, err := Encode(nil, []string{"v", "v"}, []any{1, true})
	if err != nil {
		t.Fatal(err)
	}
	if got := Lookup(Value{Type: 3, Raw: string(data)}, "v"); got != true {
		t.Fatalf("want last occurrence, got %v", got)
	}
	// A malformed second element must invalidate even an earlier match.
	data[len(data)-2] = 2 // invalid boolean
	if got := Lookup(Value{Type: 3, Raw: string(data)}, "v"); got != nil {
		t.Fatalf("invalid document returned %v", got)
	}
}

func FuzzDecode(f *testing.F) {
	f.Add(fixture(5, []byte{0, 0, 0, 0, 2}))
	f.Add(fixture(3, fixture(16, []byte{1, 2, 3, 4})))
	f.Fuzz(func(t *testing.T, b []byte) { _ = Decode(b, map[string]any{}) })
}

func TestBinaryOwnership(t *testing.T) {
	for i := range 256 {
		src := []byte{0, 255}
		v := NewBinary(byte(i), src)
		src[1] = 0
		data, subtype, ok := v.Binary()
		if !ok || subtype != byte(i) || !bytes.Equal(data, []byte{0, 255}) {
			t.Fatalf("subtype %x: %x", i, data)
		}
		data[0] = 1
		again, _, _ := v.Binary()
		if again[0] != 0 {
			t.Fatal("Binary shared its buffer")
		}
	}
}

func TestDepthLimit(t *testing.T) {
	doc := fixture(10, nil)
	for range maxDepth {
		doc = fixture(3, doc)
	}
	if err := Decode(doc, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if Decode(fixture(3, doc), map[string]any{}) == nil {
		t.Fatal("excessive nesting accepted")
	}
}
