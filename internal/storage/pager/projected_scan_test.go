package pager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestProjectedRowValidation(t *testing.T) {
	row := make([]any, 4)
	mask := []bool{false, true}
	data := marshalRow([]any{int64(10), int64(11), "ok"}, nil, true)
	if err := decodeProjectedRow(data, row, mask, false); err != nil || !reflect.DeepEqual(row, []any{nil, 11.0, nil, nil}) {
		t.Fatalf("short projected row %v, error %v", row, err)
	}
	for _, bad := range [][]byte{
		data[:len(data)-1], append(data, 0), {1, 0, tagJSON, 1, 0, 0, 0, '{'},
		{1, 0, tagBSON, 0, 0, 0, 0}, {1, 0, tagCompactInt, 255},
	} {
		if err := decodeProjectedRow(bad, row, mask, true); err == nil {
			t.Fatalf("invalid unselected field accepted in %x", bad)
		}
	}
}

func TestProjectedDeferredFields(t *testing.T) {
	pending := deferredFields{filter: []bool{false, true, false, false, false}}
	want := []any{int64(-400), "match", []float64{1, 2}, []byte{4, 5}, strings.Repeat("x", 70000)}
	row := make([]any, len(want))
	for _, compact := range []bool{true, false} {
		data := marshalRow(want, nil, compact)
		if err := pending.decode(data, row, nil, true); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(row, []any{nil, "match", nil, nil, nil}) {
			t.Fatal("materialized fields before the filter")
		}
		if err := pending.finish(data, row, true); err != nil || !reflect.DeepEqual(row, want) {
			t.Fatalf("incomplete projection, compact=%t: %v", compact, err)
		}
		short := marshalRow([]any{nil}, nil, compact)
		if err := pending.decode(short, row, nil, true); err != nil {
			t.Fatal(err)
		}
		if err := pending.finish(short, row, true); err != nil || !reflect.DeepEqual(row, make([]any, len(want))) {
			t.Fatalf("retained fields from previous row: %v", err)
		}
	}
	if err := pending.decode([]byte{1, 0, tagJSON, 1, 0, 0, 0, '{'}, row, nil, true); err == nil {
		t.Fatal("deferred invalid JSON")
	}
}

// Split the length headers, values and optional inline tail at different
// offsets. The projected row stays small across multiple omitted fields.
func TestOverflowProjectionFragments(t *testing.T) {
	data := marshalRow([]any{
		int64(7), make([]byte, 70000), "keep", make([]float64, 9000), int64(12),
		strings.Repeat("x", 70000), []byte{4, 5}, make([]byte, 65535),
	}, nil, true)
	mask := []bool{true, false, true, false, true, false, true, false}
	for _, step := range []int{1, 5, 37, 4096, 65536} {
		for _, tail := range []int{0, 19, 300} {
			p := overflowProjection{offset: 2, keep: func(i int) bool { return mask[i] }}
			var dst []byte
			body := len(data) - tail
			for i := 0; i < body; i += step {
				end := min(i+step, body)
				dst = p.appendPage(dst, data[i:end], len(data)-end)
			}
			dst = append(dst, data[body+p.skip:]...)
			row := make([]any, len(mask))
			if err := decodeProjectedRow(dst, row, mask, true); err != nil {
				t.Fatalf("step %d tail %d: %v", step, tail, err)
			}
			if len(dst) > 40 || !reflect.DeepEqual(row, []any{int64(7), nil, "keep", nil, int64(12), nil, []byte{4, 5}, nil}) {
				t.Fatalf("step %d tail %d: compacted size %d, row %v", step, tail, len(dst), row)
			}
		}
	}
	// A declared length beyond the physical chain must remain visible to
	// the consumer, even when the requested projection skips that field.
	binary.LittleEndian.PutUint32(data[5:], 1<<24)
	p := overflowProjection{offset: 2, keep: func(int) bool { return false }}
	buf := p.appendPage(nil, data[:256], len(data)-256)
	buf = p.appendPage(buf, data[256:], 0)
	if err := decodeProjectedRow(buf, make([]any, len(mask)), mask, true); err == nil {
		t.Fatal("omitted invalid BLOB length")
	}
}

func TestProjectedOverflowRejectsCorruptSkippedPage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "projection.pages")
	w, err := NewPageBackend(PageBackendConfig{Path: path, ArtifactBuild: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	table := &TableData{Name: "data", Columns: []ColumnInfo{{Name: "id"}, {Name: "payload"}},
		Rows: [][]any{{1, []byte{2}}, {2, bytes.Repeat([]byte{7}, 600<<10)}},
	}
	if err := w.SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	entry, err := w.TableEntry("default", table.Name)
	if err != nil {
		t.Fatal(err)
	}
	tree := NewBTree(w.pager, entry.RootPageID)
	head := fixtureOverflowHead(t, tree, RowKey(1))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteAt([]byte{0xff}, int64(head+2)*DefaultPageSize+overflowDataOff)
	if closeErr := file.Close(); err != nil || closeErr != nil {
		t.Fatalf("corrupt page: %v %v", err, closeErr)
	}
	r, err := NewPageBackend(PageBackendConfig{Path: path, ReadOnly: true, MaxCachePages: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	scan := RowProjection{Root: entry.RootPageID, Width: 2, Columns: []bool{true}}
	for _, ids := range [][]int64{nil, {0, 1}} {
		scan.RowIDs = ids
		for _, stop := range []bool{true, false} {
			n := 0
			err := r.ScanProjectedRows(t.Context(), scan, func(id int, row []any) (bool, error) {
				if id != 0 || row[1] != nil {
					return false, errors.New("unexpected projected row")
				}
				n++
				return !stop, nil
			})
			if n != 1 || stop && err != nil || !stop && (err == nil || !strings.Contains(err.Error(), "CRC mismatch")) {
				t.Fatalf("stop %t, IDs %v: visits %d err %v", stop, ids, n, err)
			}
			if pins := r.pager.CacheStats().PinnedPages; pins != 0 {
				t.Fatalf("pinned pages: %d", pins)
			}
		}
	}
}
