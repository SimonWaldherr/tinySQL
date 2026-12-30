package pager

import (
	"bytes"
	"testing"
)

func TestVectorColumnPayload(t *testing.T) {
	blob := bytes.Repeat([]byte{7}, 65536)
	row := marshalRow([]any{int64(42), "name", []float64{1, 2}, blob, true, nil, map[string]any{"key": "value"}}, nil, true)
	tag, got, err := vectorColumnPayload(row, 3, nil)
	if err != nil || tag != tagLongBytes || !bytes.Equal(got, blob) || cap(got) != len(blob) {
		t.Fatalf("long vector: tag %d, size %d, err=%v", tag, len(got), err)
	}
	for _, n := range []int{0, 1, 2, 4, 12, 16, 32, len(row) - 1} {
		if _, _, err := vectorColumnPayload(row[:n], 3, nil); err == nil {
			t.Fatalf("accepted row truncated at %d", n)
		}
	}
	if _, _, err := vectorColumnPayload(append(row, 0), 3, nil); err == nil {
		t.Fatal("accepted trailing byte")
	}
}

func TestVectorColumnPredicates(t *testing.T) {
	const id = int64(1<<53 + 1)
	for _, compact := range []bool{false, true} {
		cells := []any{id, []float64{1, 2}, "scope", true, int64(33), 1.5}
		row := marshalRow(cells, nil, compact)
		scope := "scope"
		predicates := []VectorPredicate{
			{Column: 0, Match: func(v any) bool { return v == id }},
			{Column: 2, EqualText: &scope, Match: func(v any) bool { return v == scope }},
			{Column: 3, Match: func(v any) bool { return v == true }},
			{Column: 4, Match: func(v any) bool { return v == int64(33) }},
			{Column: 5, Match: func(v any) bool { return v == 1.5 }},
		}
		if tag, _, err := vectorColumnPayload(row, 1, predicates); tag != tagVecF64 || err != nil {
			t.Fatalf("matching row: tag %x, err %v", tag, err)
		}
		short := marshalRow(cells[:5], nil, compact)
		if tag, _, err := vectorColumnPayload(short, 1, predicates); tag != tagNil || err != nil {
			t.Fatalf("missing field: tag %x, err %v", tag, err)
		}
		predicates[0].Match = func(v any) bool { return v == (id - 1) }
		if tag, _, err := vectorColumnPayload(row, 1, predicates); tag != tagNil || err != nil {
			t.Fatalf("neighboring ID: tag %x, err %v", tag, err)
		}
		if _, _, err := vectorColumnPayload(row[:len(row)-1], 1, predicates); err == nil {
			t.Fatal("filter rejection hid a truncated trailing field")
		}
	}
}
