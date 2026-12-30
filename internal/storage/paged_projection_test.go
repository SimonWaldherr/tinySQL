package storage

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
)

const projectedLargeID int64 = 1<<53 + 1

func projectedPayloadFixture(tb testing.TB, count int) *PagedIndexBackend {
	tb.Helper()
	dir := tb.TempDir()
	writer, err := NewPagedIndexBackend(dir, 2<<20, false)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = writer.Close() })
	table := NewTable("items", []Column{
		{Name: "id", Type: IntType}, {Name: "data", Type: BlobType},
		{Name: "embedding", Type: BlobType}, {Name: "kind", Type: TextType},
	}, false)
	blob := bytes.Repeat([]byte{0x5a}, 512<<10)
	for i := range count {
		table.Rows = append(table.Rows, []any{projectedLargeID + int64(i), blob, []byte{byte(i), 0, 0, 0}, "a"})
	}
	if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
		tb.Fatal(err)
	}
	if err := writer.SaveTable("default", table); err != nil {
		tb.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		tb.Fatal(err)
	}
	reader, err := NewPagedIndexBackend(dir, 256<<10, true)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = reader.Close() })
	return reader
}

func TestPagedIndexProjectedRows(t *testing.T) {
	const count = 10
	reader := projectedPayloadFixture(t, count)
	// Schema hydration releases the original catalog entry.
	if _, err := reader.IndexMetadata("default", "items"); err != nil {
		t.Fatal(err)
	}
	if n, err := reader.TableRowCount("default", "items"); n != count || err != nil {
		t.Fatalf("count=%d error=%v", n, err)
	}
	mask := []bool{true, false, true, true}
	var got []int
	visit := func(id int, row []any) (bool, error) {
		if len(row) != 4 || row[0] != projectedLargeID+int64(id) || row[1] != nil || !bytes.Equal(row[2].([]byte), []byte{byte(id), 0, 0, 0}) || row[3] != "a" {
			t.Fatalf("unexpected projected values for row %d", id)
		}
		got = append(got, id)
		return len(got) < 4, nil
	}
	err := reader.ScanProjectedRows(t.Context(), "default", "items", mask, visit)
	if err != nil || !slices.Equal(got, []int{0, 1, 2, 3}) {
		t.Fatalf("visits %v err %v", got, err)
	}
	got = got[:0]
	err = reader.ScanProjectedRowsFrom(t.Context(), "default", "items", 8, mask, visit)
	if err != nil || !slices.Equal(got, []int{8, 9}) {
		t.Fatalf("resumed visits %v err %v", got, err)
	}
	got = got[:0]
	err = reader.VisitProjectedRows(t.Context(), "default", "items", []int64{8, 1, 8, 2, 9}, mask, visit)
	if err != nil || !slices.Equal(got, []int{8, 1, 8, 2}) {
		t.Fatalf("lookups %v err %v", got, err)
	}
	got = got[:0]
	if err := reader.VisitProjectedRows(t.Context(), "default", "items", nil, nil, visit); err != nil || len(got) != 0 {
		t.Fatalf("empty list: visits %v err %v", got, err)
	}
	sentinel := errors.New("stop")
	err = reader.ScanProjectedRows(t.Context(), "default", "items", nil, func(id int, row []any) (bool, error) {
		if len(row[1].([]byte)) != 512<<10 {
			t.Fatal("missing payload with nil mask")
		}
		return true, sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("callback error: %v", err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	err = reader.ScanProjectedRows(ctx, "default", "items", mask, func(id int, row []any) (bool, error) {
		cancel(sentinel)
		return true, nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("canceled scan: %v", err)
	}
	scope := "a"
	err = reader.ScanVectorColumn(t.Context(), "default", "items", 2, 1, VectorScanFilter{
		Predicates: []VectorPredicate{{Column: 3, EqualText: &scope}},
	}, func(id int, _ []float64, raw []byte, _ string) {
		if len(raw) != 4 || raw[0] != byte(id) {
			t.Fatal("incorrect vector after omitted payload")
		}
		got = append(got, id)
	})
	if err != nil || len(got) != count {
		t.Fatalf("vector rows: %v err %v", got, err)
	}
	if stats := reader.Stats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
		t.Fatalf("pager stats: %+v", stats)
	}
}

func BenchmarkPagedIndexProjectedPayload(b *testing.B) {
	const count = 32
	reader := projectedPayloadFixture(b, count)
	for _, name := range []string{"full", "id"} {
		b.Run(name, func(b *testing.B) {
			var columns []bool
			if name == "id" {
				columns = []bool{true}
			}
			b.SetBytes(count * (512 << 10))
			b.ReportAllocs()
			for b.Loop() {
				n := 0
				err := reader.ScanProjectedRows(b.Context(), "default", "items", columns, func(id int, row []any) (bool, error) {
					if row[0] != projectedLargeID+int64(id) {
						b.Fatal("incorrect ID")
					}
					n++
					return true, nil
				})
				if err != nil || n != count {
					b.Fatalf("visits %d error %v", n, err)
				}
			}
		})
	}
}
