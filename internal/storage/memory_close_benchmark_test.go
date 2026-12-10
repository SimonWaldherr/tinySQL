package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkMemoryClose(b *testing.B) {
	for _, workload := range []struct {
		name     string
		rows     int
		ext      string
		existing bool
	}{
		{"small", 1024, ".gob", false},
		{"large", 131072, ".gob", false},
		{"gzip", 16384, ".gob.gz", false},
		{"legacy", 65536, ".gob", true},
	} {
		b.Run(workload.name, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "readings"+workload.ext)
			table := NewTable("readings", []Column{
				{Name: "id", Type: IntType},
				{Name: "timestamp", Type: Int64Type},
				{Name: "station", Type: IntType},
				{Name: "value", Type: Float64Type},
				{Name: "unit", Type: TextType},
				{Name: "valid", Type: BoolType},
			}, false)
			table.Rows = make([][]any, workload.rows)
			for i := range table.Rows {
				var value any
				if i%7 != 0 {
					value = float64(i%1000) / 8
				}
				table.Rows[i] = []any{i, int64(1_730_000_000 + i), i % 16, value, "celsius", i%11 != 0}
			}
			if workload.existing {
				// An explicit save from a plain in-memory DB gives us a legacy
				// snapshot to reopen through the configured close path.
				seed := NewDB()
				if err := seed.Put("default", table); err != nil {
					b.Fatal(err)
				}
				if err := SaveToFile(seed, path); err != nil {
					b.Fatal(err)
				}
			}

			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				if !workload.existing {
					if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
						b.Fatal(err)
					}
				}
				db, err := OpenDB(StorageConfig{Mode: ModeMemory, Path: path})
				if err != nil {
					b.Fatal(err)
				}
				if !workload.existing {
					if err := db.Put("default", table); err != nil {
						b.Fatal(err)
					}
				}
				b.StartTimer()
				if err := db.Close(); err != nil {
					b.Fatal(err)
				}
			}

			info, err := os.Stat(path)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(info.Size()), "file-bytes/op")
			loaded, err := OpenDB(StorageConfig{Mode: ModeMemory, Path: path, ReadOnly: true})
			if err != nil {
				b.Fatal(err)
			}
			got, err := loaded.Get("default", table.Name)
			if err != nil {
				b.Fatal(err)
			}
			if len(got.Rows) != workload.rows {
				b.Fatalf("restored %d rows, want %d", len(got.Rows), workload.rows)
			}
			if err := loaded.Close(); err != nil {
				b.Fatal(err)
			}
		})
	}
}
