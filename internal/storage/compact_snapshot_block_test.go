package storage

import (
	"bytes"
	"encoding/gob"
	"math"
	"reflect"
	"testing"
	"time"
)

func TestCompactGobBlockTypedValues(t *testing.T) {
	rows := [][]any{
		{int(1), int64(math.MinInt64), math.Copysign(0, -1), "", false, []byte(nil), []float64{1.25, 2}, nil},
		{nil, int64(math.MaxInt64), nil, " \t text \n", nil, []byte{0, 0xff}, nil, nil},
		{int(-2), nil, 1.25, nil, true, nil, []float64(nil), nil},
		{int(3), int64(4), 2.5, " \t text \n", false, []byte{}, []float64{}, nil},
		{int(4), int64(5), 3.5, "", true, nil, nil, nil},
	}
	width := len(rows[0])
	var packer compactGobPacker
	block := packer.pack(rows, width)
	if block.Rows != nil || len(block.Columns) != width {
		t.Fatal("homogeneous columns should use the packed representation")
	}
	got := compactGobBlockRoundTrip(t, block, width)
	// Match the old GOB semantics for zero-length byte and vector cells.
	want := legacyGobRowsRoundTrip(t, rows)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("packed rows changed: got %#v, want %#v", got, want)
	}
	if !math.Signbit(got[0][2].(float64)) {
		t.Fatal("packed float lost its sign bit")
	}
	_ = append(got[0], "extra column")
	if got[1][0] != nil {
		t.Fatal("appending to a decoded row overwrote the next row")
	}
}

func TestCompactGobBlockFallback(t *testing.T) {
	for _, tt := range []struct {
		name string
		rows [][]any
	}{
		{"mixed concrete types", [][]any{{int(1)}, {int64(2)}}},
		{"ragged width", [][]any{{int(1)}, {int(2), nil}, nil}},
		{"custom Gob type", [][]any{{time.Unix(100, 0).UTC()}, {nil}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var packer compactGobPacker
			block := packer.pack(tt.rows, 1)
			if block.Rows == nil || len(block.Columns) != 0 {
				t.Fatal("block should retain the raw GOB rows")
			}
			got := compactGobBlockRoundTrip(t, block, 1)
			want := legacyGobRowsRoundTrip(t, tt.rows)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("fallback rows changed: got %#v, want %#v", got, want)
			}
		})
	}
}

func TestCompactGobPackerReuseAcrossBlocks(t *testing.T) {
	var packer compactGobPacker
	blocks := [][][]any{
		{{nil, "one"}, {1, "two"}, {2, "three"}},
		{{3, []byte{4}}, {4, nil}, {nil, nil}},
		{{5, []byte{6}}, {int64(6), []byte{7}}}, // untyped fallback
		{{7, []byte{8}}, {8, []byte{9}}},
		{{nil, nil}},
		{{nil, "last"}, {9, nil}},
	}
	for i, rows := range blocks {
		block := packer.pack(rows, len(rows[0]))
		if got, want := compactGobBlockRoundTrip(t, block, len(rows[0])), legacyGobRowsRoundTrip(t, rows); !reflect.DeepEqual(got, want) {
			t.Fatalf("block %d: got %#v, want %#v", i, got, want)
		}
	}
}

func TestCompactGobBlockRejectsCorruptShape(t *testing.T) {
	cases := map[string]compactGobBlock{
		"zero count":       {},
		"huge count":       {RowCount: compactGobMaxBlockRows + 1},
		"raw count":        {RowCount: 2, Rows: [][]any{{1}}},
		"ambiguous fields": {RowCount: 1, Rows: [][]any{{1}}, Columns: []compactGobColumn{{}}},
		"wrong width":      {RowCount: 1, Columns: []compactGobColumn{{}, {}}},
		"unknown kind":     {RowCount: 1, Columns: []compactGobColumn{{Kind: 255}}},
		"wrong value type": {RowCount: 1, Columns: []compactGobColumn{{Kind: compactGobInt, Text: []string{"1"}}}},
		"missing value":    {RowCount: 2, Columns: []compactGobColumn{{Kind: compactGobInt, Ints: []int{1}}}},
		"extra value":      {RowCount: 1, Columns: []compactGobColumn{{Kind: compactGobInt, Ints: []int{1, 2}}}},
		"short bitmap":     {RowCount: 10, Columns: []compactGobColumn{{Kind: compactGobInt, Nulls: []byte{1}}}},
		"stray null bit":   {RowCount: 1, Columns: []compactGobColumn{{Kind: compactGobInt, Ints: []int{1}, Nulls: []byte{2}}}},
	}
	for name, block := range cases {
		t.Run(name, func(t *testing.T) {
			if err := block.validate(1); err == nil {
				t.Fatal("decoded a malformed block")
			}
		})
	}
}

func compactGobBlockRoundTrip(t *testing.T, block compactGobBlock, width int) [][]any {
	t.Helper()
	var wire bytes.Buffer
	if err := gob.NewEncoder(&wire).Encode(block); err != nil {
		t.Fatal(err)
	}
	var decoded compactGobBlock
	if err := gob.NewDecoder(&wire).Decode(&decoded); err != nil {
		t.Fatal(err)
	}
	if err := decoded.validate(width); err != nil {
		t.Fatal(err)
	}
	return decoded.unpack(nil, width)
}

func legacyGobRowsRoundTrip(t *testing.T, rows [][]any) [][]any {
	t.Helper()
	var wire bytes.Buffer
	if err := gob.NewEncoder(&wire).Encode(rows); err != nil {
		t.Fatal(err)
	}
	var decoded [][]any
	if err := gob.NewDecoder(&wire).Decode(&decoded); err != nil {
		t.Fatal(err)
	}
	return decoded
}
