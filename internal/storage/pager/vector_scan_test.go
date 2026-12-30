package pager

import (
	"bytes"
	"testing"
)

func TestVectorColumnPayload(t *testing.T) {
	blob := bytes.Repeat([]byte{7}, 65536)
	row := marshalRow([]any{int64(42), "name", []float64{1, 2}, blob, true, nil, map[string]any{"key": "value"}}, nil, true)
	tag, got, err := vectorColumnPayload(row, 3)
	if err != nil || tag != tagLongBytes || !bytes.Equal(got, blob) || cap(got) != len(blob) {
		t.Fatalf("long vector: tag %d, size %d, err=%v", tag, len(got), err)
	}
	for _, n := range []int{0, 1, 2, 4, 12, 16, 32, len(row) - 1} {
		if _, _, err := vectorColumnPayload(row[:n], 3); err == nil {
			t.Fatalf("accepted row truncated at %d", n)
		}
	}
	if _, _, err := vectorColumnPayload(append(row, 0), 3); err == nil {
		t.Fatal("accepted trailing byte")
	}
}
