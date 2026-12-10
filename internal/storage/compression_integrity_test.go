package storage

import (
	"compress/gzip"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func corruptGzipTrailer(t *testing.T, path string) {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(content) < 18 {
		t.Fatalf("gzip fixture is too short: %d bytes", len(content))
	}
	content[len(content)-8] ^= 1 // CRC32 in the 8-byte trailer.
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCompressedTableRejectsCorruptTrailer(t *testing.T) {
	for _, mode := range []StorageMode{ModeDisk, ModeJSON} {
		t.Run(mode.String(), func(t *testing.T) {
			dir := t.TempDir()
			db, err := OpenDB(StorageConfig{Mode: mode, Path: dir, CompressFiles: true})
			if err != nil {
				t.Fatal(err)
			}
			table := NewTable("events", []Column{{Name: "id", Type: IntType}}, false)
			table.Rows = [][]any{{42}}
			if err := db.Put("default", table); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			paths, err := filepath.Glob(filepath.Join(dir, "*", "*.gz"))
			if err != nil || len(paths) != 1 {
				t.Fatalf("compressed table paths: %v, err=%v", paths, err)
			}
			corruptGzipTrailer(t, paths[0])
			reader, err := OpenDB(StorageConfig{Mode: mode, Path: dir, CompressFiles: true, ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			if _, err := reader.Get("default", "events"); !errors.Is(err, gzip.ErrChecksum) {
				t.Fatalf("corrupted table: got %v, want gzip checksum error", err)
			}
		})
	}
}

func TestCompressedCheckpointRejectsCorruptTrailer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.gz")
	db := NewDB()
	defer db.Close()
	table := NewTable("events", []Column{{Name: "id", Type: IntType}}, false)
	table.Rows = [][]any{{42}}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	if err := SaveToFile(db, path, uint64(3), uint64(4), uint64(2)); err != nil {
		t.Fatal(err)
	}
	corruptGzipTrailer(t, path)
	if _, err := LoadFromFile(path); !errors.Is(err, gzip.ErrChecksum) {
		t.Fatalf("corrupted snapshot: got %v, want gzip checksum error", err)
	}
	if _, err := ReadCheckpointWatermark(path); !errors.Is(err, gzip.ErrChecksum) {
		t.Fatalf("corrupted watermark: got %v, want gzip checksum error", err)
	}
	if _, err := ReadCheckpointEpoch(path); !errors.Is(err, gzip.ErrChecksum) {
		t.Fatalf("corrupted epoch: got %v, want gzip checksum error", err)
	}
	if _, err := ReadCheckpointDataWatermark(path); !errors.Is(err, gzip.ErrChecksum) {
		t.Fatalf("corrupted data watermark: got %v, want gzip checksum error", err)
	}
	loaded := NewDB()
	defer loaded.Close()
	if _, err := loadGOBInto(loaded, path, nil); !errors.Is(err, gzip.ErrChecksum) {
		t.Fatalf("corrupted snapshot into DB: got %v, want gzip checksum error", err)
	}
	if _, err := loaded.Get("default", "events"); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("failed checkpoint load published a table: %v", err)
	}
}

func BenchmarkCompressedRowBlockFrame(b *testing.B) {
	payload := make([]byte, 64<<10)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := encodeFramePayload(payload, true); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeCompressedRowBlockFrame(b *testing.B) {
	payload, err := encodeFramePayload(make([]byte, 64<<10), true)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(64 << 10)
	b.ReportAllocs()
	for b.Loop() {
		var decoded []byte
		if err := decodeFramePayload(payload, true, &decoded); err != nil {
			b.Fatal(err)
		}
	}
}
