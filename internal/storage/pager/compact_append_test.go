package pager

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestCompactAppendRowsReopenWithDefaultReader(t *testing.T) {
	rows := make([][]any, 49)
	for i := range rows {
		size := 3000
		if i == len(rows)-1 {
			size = 5000
		}
		rows[i] = []any{int64(i), bytes.Repeat([]byte{byte(i)}, size)}
	}
	write := func(compact bool) (string, int64) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "tiles.pages")
		pb, err := NewPageBackend(PageBackendConfig{Path: path, CompactAppendRows: compact, MaxCachePages: 16})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pb.Close() })
		if err := pb.SaveTable("default", &TableData{
			Name: "tiles", Columns: []ColumnInfo{{Name: "id"}, {Name: "payload"}},
		}); err != nil {
			t.Fatal(err)
		}
		for start := 0; start < len(rows); start += 7 {
			first, err := pb.AppendRows("default", "tiles", rows[start:min(start+7, len(rows))], nil)
			if err != nil || first != int64(start) {
				t.Fatalf("append rows at %d: first=%d err=%v", start, first, err)
			}
		}
		if err := pb.Close(); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return path, info.Size()
	}
	_, standard := write(false)
	path, compact := write(true)
	if compact >= standard*3/4 {
		t.Fatalf("compact file = %d bytes, standard = %d bytes", compact, standard)
	}

	reader, err := NewPageBackend(PageBackendConfig{Path: path, ReadOnly: true, MaxCachePages: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	got := 0
	err = reader.ScanTableRows("default", "tiles", func(row []any) bool {
		if got >= len(rows) || len(row) != 2 || row[0] != float64(got) {
			t.Errorf("unexpected row header at offset %d", got)
			return false
		}
		if payload, ok := row[1].([]byte); !ok || !bytes.Equal(payload, rows[got][1].([]byte)) {
			t.Errorf("unexpected payload at offset %d", got)
			return false
		}
		got++
		return true
	})
	if err != nil || got != len(rows) {
		t.Fatalf("row scan: got %d of %d rows, err=%v", got, len(rows), err)
	}
}
