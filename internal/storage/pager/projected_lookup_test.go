package pager

import (
	"context"
	"errors"
	"testing"
)

func TestProjectedUniqueLookup(t *testing.T) {
	p := newTestPager(t)
	tx, err := p.BeginTx()
	if err != nil {
		t.Fatal(err)
	}
	table, err := CreateBTree(p, tx)
	if err != nil {
		t.Fatal(err)
	}
	index, err := CreateBTree(p, tx)
	if err != nil {
		t.Fatal(err)
	}
	for i, size := range []int{32, 512 << 10, 512 << 10} {
		data := MarshalRow([]any{make([]byte, size), []byte{byte(i)}, map[string]any{"valid": true}}, nil)
		if i == 2 {
			data[len(data)-1] = '!' // Break the JSON while retaining valid page checksums.
		}
		if err := table.Insert(tx, RowKey(int64(i)), data); err != nil {
			t.Fatal(err)
		}
		if err := index.Insert(tx, []byte{byte(i)}, appendRowIDs(nil, []int{i})); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.CommitTx(tx); err != nil {
		t.Fatal(err)
	}
	pb := &PageBackend{pager: p}
	lookup := func(ctx context.Context, key byte) ([]any, bool, error) {
		return pb.LookupProjectedUniqueIndexRowByRoot(ctx, table.Root(), index.Root(), "unique", []byte{key}, []bool{false, true, false})
	}
	for _, key := range []byte{0, 1, 0, 1} {
		row, found, err := lookup(t.Context(), key)
		if err != nil || !found || len(row) != 3 || row[0] != nil || row[1].([]byte)[0] != key || row[2] != nil {
			t.Fatalf("key %d: unexpected projection, found=%v error=%v", key, found, err)
		}
		row[1].([]byte)[0]++ // A subsequent lookup must see the stored bytes.
	}
	row, found, err := pb.LookupProjectedUniqueIndexRowByRoot(t.Context(), table.Root(), index.Root(), "unique", []byte{1}, []bool{true, false, true})
	if err != nil || !found || row[1] != nil || row[2].(map[string]any)["valid"] != true {
		t.Fatalf("projected document: found=%v error=%v", found, err)
	}
	if payload := row[0].([]byte); len(payload) != 512<<10 || cap(payload) != len(payload) {
		t.Fatalf("overflow BLOB: length=%d capacity=%d", len(payload), cap(payload))
	}
	if row, found, err := lookup(t.Context(), 2); err == nil || found || row != nil {
		t.Fatalf("missing validation of unselected JSON: found=%v error=%v", found, err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("stop")
	cancel(cause)
	if _, _, err := lookup(ctx, 1); !errors.Is(err, cause) {
		t.Fatalf("lost cancellation cause: %v", err)
	}
}
