package pager

import (
	"fmt"
	"path/filepath"
	"runtime"
	"testing"
)

func BenchmarkPageBufferPoolStartup(b *testing.B) {
	for _, limit := range []int{1024, 131072} {
		b.Run(fmt.Sprintf("pages=%d", limit), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				pool := newPageBufferPool(limit, false)
				runtime.KeepAlive(pool)
			}
		})
	}
}

func BenchmarkPageBackendLoadLargeVectors(b *testing.B) {
	const rowCount, dimensions = 4096, 768
	path := filepath.Join(b.TempDir(), "vectors.pages")
	writer, err := NewPageBackend(PageBackendConfig{Path: path, ArtifactBuild: true})
	if err != nil {
		b.Fatal(err)
	}
	vector := make([]float64, dimensions)
	for i := range vector {
		vector[i] = float64(i) * 0.001
	}
	table := &TableData{Name: "vectors", Columns: []ColumnInfo{{Name: "id"}, {Name: "vector"}}, Rows: make([][]any, rowCount)}
	for i := range table.Rows {
		table.Rows[i] = []any{int64(i), vector}
	}
	if err = writer.SaveTable("default", table); err != nil {
		b.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		b.Fatal(err)
	}
	reader, err := NewPageBackend(PageBackendConfig{Path: path, ReadOnly: true, MaxCacheBytes: 64 << 20})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = reader.Close() })
	if _, err := reader.LoadTable("default", table.Name); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		got, err := reader.LoadTable("default", table.Name)
		if err != nil || len(got.Rows) != rowCount {
			b.Fatalf("load vectors: %v", err)
		}
	}
}

func BenchmarkMarshalRowEmbeddingBuffers(b *testing.B) {
	for _, dims := range []int{768, 1536} {
		vector := make([]float64, dims)
		for i := range vector {
			vector[i] = float64(i) * 0.001
		}
		row := []any{float64(1), "doc", vector}
		b.Run(fmt.Sprintf("dims=%d/fresh", dims), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				encoded := MarshalRow(row, nil)
				runtime.KeepAlive(encoded)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/reused", dims), func(b *testing.B) {
			buf := MarshalRow(row, nil)
			b.ReportAllocs()
			for b.Loop() {
				buf = MarshalRow(row, buf)
			}
		})
	}
}
