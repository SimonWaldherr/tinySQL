package pager

import (
	"bytes"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPageBackendOverflowScansKeepRowsIndependent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "payloads.pages")
	writer, err := NewPageBackend(PageBackendConfig{Path: path, ArtifactBuild: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	table := &TableData{Name: "data", Columns: []ColumnInfo{{Name: "id"}, {Name: "payload"}, {Name: "vector"}}}
	for i, size := range []int{24, 10 << 10, 90 << 10, 320 << 10, 10 << 10, 16} {
		payload := bytes.Repeat([]byte{byte(i)}, size)
		table.Rows = append(table.Rows, []any{float64(i), payload, []float64{float64(size), float64(i)}})
	}
	if err := writer.SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := NewPageBackend(PageBackendConfig{Path: path, ReadOnly: true, MaxCachePages: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	loaded, err := reader.LoadTable("default", table.Name)
	if err != nil {
		t.Fatal(err)
	}
	var streamed [][]any
	if err := reader.ScanTableRows("default", table.Name, func(row []any) bool {
		streamed = append(streamed, row)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	var batched [][]any
	var cursor []byte
	for {
		rows, key, done, err := reader.ScanTableRowsBatch("default", table.Name, cursor, 3)
		if err != nil {
			t.Fatal(err)
		}
		batched = append(batched, rows...)
		if done {
			break
		}
		cursor = key
	}
	for _, result := range []struct {
		name string
		rows [][]any
	}{{"load", loaded.Rows}, {"stream", streamed}, {"batch", batched}} {
		if !reflect.DeepEqual(result.rows, table.Rows) {
			t.Fatalf("%s: rows differ from source", result.name)
		}
		// Mutating a retained BLOB must not change another scan or pager data.
		result.rows[1][1].([]byte)[0] ^= 0xff
		result.rows[3][1].([]byte)[0] ^= 0xff
	}
	loadedAgain, err := reader.LoadTable("default", table.Name)
	if err != nil || !reflect.DeepEqual(loadedAgain.Rows, table.Rows) {
		t.Fatalf("reopen after mutating a retained BLOB: %v", err)
	}
}
