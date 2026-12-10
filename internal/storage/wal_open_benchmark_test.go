package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkOpenWALCheckpoint(b *testing.B) {
	const rows = 32_768
	db := NewDB()
	table := NewTable("readings", benchWALCols, false)
	table.Rows = make([][]any, rows)
	for i := range rows {
		table.Rows[i] = benchWALRow(i)
	}
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	for _, spec := range []struct {
		name     string
		mode     StorageMode
		compress bool
	}{
		{name: "WAL", mode: ModeWAL},
		{name: "AdvancedWAL", mode: ModeAdvancedWAL},
		{name: "AdvancedWALGzip", mode: ModeAdvancedWAL, compress: true},
	} {
		b.Run(spec.name, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "readings")
			checkpoint, walPath := path, path+".wal"
			fields := []any{uint64(2048)}
			if spec.mode == ModeAdvancedWAL {
				walPath, checkpoint = path, path+".checkpoint"
				fields = append(fields, uint64(716), uint64(2046))
			}
			if spec.compress {
				checkpoint += ".gz"
			}
			if err := SaveToFile(db, checkpoint, fields...); err != nil {
				b.Fatal(err)
			}
			if err := os.WriteFile(walPath, nil, 0o644); err != nil {
				b.Fatal(err)
			}

			cfg := StorageConfig{Mode: spec.mode, Path: path, CompressFiles: spec.compress, WALSync: WALSyncNormal}
			b.ReportAllocs()
			for b.Loop() {
				loaded, err := OpenDB(cfg)
				if err != nil {
					b.Fatal(err)
				}
				got, err := loaded.Get("default", "readings")
				if err != nil || len(got.Rows) != rows {
					b.Fatalf("load readings: %v", err)
				}
				if err := loaded.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
