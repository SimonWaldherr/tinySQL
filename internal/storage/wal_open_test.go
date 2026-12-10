package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAdvancedWALOpenCheckpointMetadata(t *testing.T) {
	const watermark, epoch = 2048, 716
	for _, spec := range []struct {
		name      string
		extra     []any
		compact   bool
		wantSince LSN
	}{
		{name: "legacy", extra: []any{uint64(watermark), uint64(epoch)}, wantSince: watermark},
		{name: "other trailing value", extra: []any{uint64(watermark), uint64(epoch), "note"}, wantSince: watermark},
		{name: "explicit zero", extra: []any{uint64(watermark), uint64(epoch), uint64(0)}, compact: true},
		{name: "data watermark", extra: []any{uint64(watermark), uint64(epoch), uint64(2046)}, compact: true, wantSince: 2046},
	} {
		t.Run(spec.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "readings.wal")
			checkpoint := path + ".checkpoint.gz"
			if err := os.WriteFile(path, nil, 0o644); err != nil {
				t.Fatal(err)
			}
			source := NewDB()
			source.compactFileSnapshots = spec.compact
			if err := SaveToFile(source, checkpoint, spec.extra...); err != nil {
				t.Fatal(err)
			}

			check := func(wal *AdvancedWAL) {
				t.Helper()
				if wal.GetNextLSN() != watermark+1 || wal.Epoch() != epoch || wal.checkpointDataWatermark != spec.wantSince {
					t.Fatalf("next LSN=%d, epoch=%d, data watermark=%d, want %d/%d/%d",
						wal.GetNextLSN(), wal.Epoch(), wal.checkpointDataWatermark, watermark+1, epoch, spec.wantSince)
				}
			}
			db, err := OpenDB(StorageConfig{Mode: ModeAdvancedWAL, Path: path, CompressFiles: true})
			if err != nil {
				t.Fatal(err)
			}
			check(db.AdvancedWAL())
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			wal, err := OpenAdvancedWAL(AdvancedWALConfig{Path: path, CheckpointPath: checkpoint})
			if err != nil {
				t.Fatal(err)
			}
			defer wal.Close()
			check(wal)
		})
	}
}
