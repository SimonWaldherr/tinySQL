package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// Use many blocks even on a small guest. Keep file I/O outside the timer.
func BenchmarkRowBlockConstrainedLoad(b *testing.B) {
	const count = 16384
	setRowBlockTuning(b, 1<<20, 1)
	rows := make([][]any, count)
	blob := bytes.Repeat([]byte{0x42}, 512)
	for i := range rows {
		rows[i] = []any{i, blob}
	}
	name := filepath.Join(b.TempDir(), "rows")
	if err := (tableFileConfig{}).writeRowBlocks(name, diskTable{Rows: rows}); err != nil {
		b.Fatal(err)
	}
	data, err := os.ReadFile(name)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		dt, err := decodeRowBlockFile(bytes.NewReader(data))
		if err != nil || len(dt.Rows) != count || dt.Rows[count-1][0] != count-1 {
			b.Fatalf("decoded %d rows: %v", len(dt.Rows), err)
		}
	}
}

// Exercise the default frame target on disk, including the reader's
// temporary buffers. GOMEMLIMIT controls the number of workers.
func BenchmarkRowBlockWorkingSet(b *testing.B) {
	const count, width = 16_384, 1024
	rows := make([][]any, count)
	blob := bytes.Repeat([]byte{0x42}, width)
	for i := range rows {
		rows[i] = []any{i, blob}
	}
	dt := diskTable{Rows: rows, Cols: []diskColumn{{Name: "id", Type: IntType}, {Name: "data", Type: BlobType}}}
	name := filepath.Join(b.TempDir(), "rows")
	write := func(b *testing.B) {
		if err := (tableFileConfig{}).writeRowBlocks(name, dt); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("write", func(b *testing.B) {
		b.SetBytes(count * width)
		b.ReportAllocs()
		for b.Loop() {
			write(b)
		}
	})
	b.Run("read", func(b *testing.B) {
		write(b)
		b.SetBytes(count * width)
		b.ReportAllocs()
		for b.Loop() {
			f, err := os.Open(name)
			if err != nil {
				b.Fatal(err)
			}
			loaded, err := decodeRowBlockFile(f)
			closeErr := f.Close()
			if err != nil || closeErr != nil || len(loaded.Rows) != count || loaded.Rows[count-1][0] != count-1 {
				b.Fatalf("read %d rows: %v, close: %v", len(loaded.Rows), err, closeErr)
			}
		}
	})
}
