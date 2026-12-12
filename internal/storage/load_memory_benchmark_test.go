package storage

import (
	"bytes"
	"io"
	"path/filepath"
	"testing"
)

func loadBenchmarkTable() *Table {
	table := NewTable("load_rows", []Column{{Name: "id", Type: IntType}, {Name: "label", Type: TextType}}, false)
	table.Rows = make([][]any, 50000)
	for i := range table.Rows {
		table.Rows[i] = []any{i, "database loading and replication fixture"}
	}
	return table
}

func BenchmarkSnapshotLoadReader(b *testing.B) {
	db := NewDB()
	if err := db.Put("default", loadBenchmarkTable()); err != nil {
		b.Fatal(err)
	}
	data, err := SaveToBytes(db)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		loaded, err := LoadFromReader(bytes.NewReader(data))
		if err != nil {
			b.Fatal(err)
		}
		table, _ := loaded.Get("default", "load_rows")
		if len(table.Rows) != 50000 {
			b.Fatal("lost rows")
		}
	}
}

func BenchmarkMemorySnapshot(b *testing.B) {
	db := NewDB()
	if err := db.Put("default", loadBenchmarkTable()); err != nil {
		b.Fatal(err)
	}
	b.Run("capture", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			tables, _ := snapshotForCheckpoint(db)
			if len(tables) != 1 || len(tables[0].Rows) != 50000 {
				b.Fatal("incomplete snapshot")
			}
		}
	})
	b.Run("encode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := SaveToWriter(db, io.Discard); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkLargeCompactSnapshot(b *testing.B) {
	const rowCount = 262_144
	db := NewDB()
	table := NewTable("readings", []Column{
		{Name: "id", Type: IntType}, {Name: "timestamp", Type: Int64Type},
		{Name: "value", Type: Float64Type}, {Name: "label", Type: TextType},
	}, false)
	table.Rows = make([][]any, rowCount)
	for i := range rowCount {
		var label any
		if i%7 != 0 {
			label = "sensor reading"
		}
		table.Rows[i] = []any{i, int64(1_730_000_000 + i), float64(i) / 3, label}
	}
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	path := filepath.Join(b.TempDir(), "readings.gob")
	if err := SaveCompactToFile(db, path); err != nil {
		b.Fatal(err)
	}
	b.Run("save", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := SaveCompactToFile(db, path); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("load", func(b *testing.B) {
		cfg := StorageConfig{Mode: ModeMemory, Path: path, ReadOnly: true}
		b.ReportAllocs()
		for b.Loop() {
			loaded, err := OpenDB(cfg)
			if err != nil {
				b.Fatal(err)
			}
			got, err := loaded.Get("default", "readings")
			if err != nil || len(got.Rows) != rowCount {
				b.Fatalf("could not restore %d rows: %v", rowCount, err)
			}
			if err := loaded.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkLegacyReplicationSnapshot(b *testing.B) {
	db, err := OpenDB(StorageConfig{Mode: ModeAdvancedWAL, Path: filepath.Join(b.TempDir(), "primary")})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if err := db.Put("default", loadBenchmarkTable()); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		data, _, _, err := SnapshotWithWatermark(db, db.AdvancedWAL())
		if err != nil {
			b.Fatal(err)
		}
		if _, err := LoadFromBytes(data); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSnapshotBytesRoundTrip(b *testing.B) {
	db := NewDB()
	defer db.Close()
	table := NewTable("items", []Column{{Name: "id", Type: IntType}}, false)
	for i := range 100 {
		table.Rows = append(table.Rows, []any{i})
	}
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		data, err := SaveToBytes(db)
		if err != nil {
			b.Fatal(err)
		}
		restored, err := LoadFromBytes(data)
		if err != nil {
			b.Fatal(err)
		}
		if err := restored.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
