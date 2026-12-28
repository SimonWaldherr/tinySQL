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
