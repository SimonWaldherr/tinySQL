//go:build !js && !wasm && !baremetal

package tileartifact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
)

// Every callback borrows the same buffer. The importer must copy payloads
// queued across callbacks and persist cells before reusing its batch.
type reusedTileArtifactSource struct {
	sizes       []int
	duplicateAt int
	failAt      int
	scanErr     error
	afterTile   func(int)
}

func (s reusedTileArtifactSource) Info(context.Context) (TileArtifactInfo, error) {
	info := TileArtifactInfo{Name: "reused.tiles", TileCount: int64(len(s.sizes)), Metadata: map[string]string{"format": "pbf", "name": "reused"}}
	for _, size := range s.sizes {
		info.TileBytes += int64(size)
		info.MaxTileBytes = max(info.MaxTileBytes, int64(size))
	}
	return info, nil
}

func (s reusedTileArtifactSource) ScanTiles(_ context.Context, emit func(TileArtifactTile) error) error {
	var size int
	for _, n := range s.sizes {
		size = max(size, n)
	}
	buffer := make([]byte, size)
	for i, n := range s.sizes {
		if s.scanErr != nil && i == s.failAt {
			return s.scanErr
		}
		for j := range buffer[:n] {
			buffer[j] = byte(i % 251)
		}
		key := i
		if s.duplicateAt > 0 && i == s.duplicateAt {
			key = 0
		}
		if err := emit(TileArtifactTile{Z: 8, X: key / 256, Y: key % 256, Data: buffer[:n]}); err != nil {
			return err
		}
		// Includes the final partial batch: mutate immediately after callback.
		for j := range buffer {
			buffer[j] = 255
		}
		if s.afterTile != nil {
			s.afterTile(i)
		}
	}
	return nil
}

func TestTileArtifactBatchReusePreservesPayloads(t *testing.T) {
	for _, tc := range []struct {
		schema MBTilesArtifactSchema
		batch  int
	}{{MBTilesSchemaFlat, 1}, {MBTilesSchemaFlat, 2}, {MBTilesSchemaFlat, 3}, {MBTilesSchemaNormalized, 3}} {
		t.Run(fmt.Sprintf("%s/%d", tc.schema, tc.batch), func(t *testing.T) {
			source := reusedTileArtifactSource{sizes: []int{0, 1, 300, 8193, 2}}
			target := filepath.Join(t.TempDir(), "dataset.tinysql")
			var published MBTilesProgress
			result, err := ImportTileArtifact(context.Background(), source, target, &MBTilesArtifactOptions{
				Schema: tc.schema, BatchSize: tc.batch, MaxMemoryBytes: 16 << 20,
				Progress: func(p MBTilesProgress) {
					if p.Phase == "published" {
						published = p
					}
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if result.Manifest.Schema != tc.schema || published.RowsRead != 5 || published.RowsWritten != 5 {
				t.Fatalf("schema/progress changed: %s, %+v", result.Manifest.Schema, published)
			}
			reader, err := OpenMBTilesReader(context.Background(), target, 4<<20)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reader.Close() })
			for i, size := range source.sizes {
				want := bytes.Repeat([]byte{byte(i % 251)}, size)
				got, found, err := reader.LookupTile(context.Background(), 8, 0, i)
				if err != nil || !found || !bytes.Equal(got, want) {
					t.Fatalf("tile %d: found=%v bytes=%d, want %d, err=%v", i, found, len(got), size, err)
				}
			}
			// Keep the published digest format independent of the importer's encoder.
			const wantDigest = "e8176bd38d42bd3f4de1597f589225ae8ca2dd1f792e1bece3d4e1b3f4596209"
			if got := result.Manifest.IndexConfig["tile_digest_sha256"]; got != wantDigest {
				t.Fatalf("tile digest changed: %v", got)
			}
		})
	}
}

func TestTileArtifactBatchFailureDoesNotPublish(t *testing.T) {
	for _, tc := range []struct {
		schema MBTilesArtifactSchema
		mode   string
	}{
		{MBTilesSchemaFlat, "source-error"}, {MBTilesSchemaFlat, "cancel"}, {MBTilesSchemaFlat, "duplicate-in-batch"},
		{MBTilesSchemaFlat, "duplicate-after-batch"}, {MBTilesSchemaFlat, "sorted-duplicate-after-batch"},
		{MBTilesSchemaNormalized, "source-error"}, {MBTilesSchemaNormalized, "duplicate-after-batch"},
	} {
		t.Run(string(tc.schema)+"/"+tc.mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			source := reusedTileArtifactSource{sizes: []int{8, 8, 8, 8, 8}}
			var wantErr error
			switch tc.mode {
			case "source-error":
				wantErr = errors.New("source failed")
				source.scanErr, source.failAt = wantErr, 3
			case "cancel":
				wantErr = context.Canceled
				source.afterTile = func(i int) {
					if i == 1 {
						cancel()
					}
				}
			case "duplicate-in-batch":
				source.duplicateAt = 1
			case "duplicate-after-batch":
				source.duplicateAt = 3
			case "sorted-duplicate-after-batch":
				source.duplicateAt = 2
			}
			parent := t.TempDir()
			target := filepath.Join(parent, "dataset.tinysql")
			if _, err := ImportTileArtifact(ctx, source, target, &MBTilesArtifactOptions{Schema: tc.schema, BatchSize: 2, MaxMemoryBytes: 16 << 20}); err == nil || (wantErr != nil && !errors.Is(err, wantErr)) {
				t.Fatalf("import error = %v, want %v", err, wantErr)
			}
			entries, err := os.ReadDir(parent)
			if err != nil || len(entries) != 0 {
				t.Fatalf("failed import left files: %v, %v", entries, err)
			}
		})
	}
}

func BenchmarkImportTileArtifactBatch(b *testing.B) {
	sizes := make([]int, 1025)
	for i := range sizes {
		sizes[i] = 64
	}
	source := reusedTileArtifactSource{sizes: sizes}
	root := b.TempDir()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		target := filepath.Join(root, fmt.Sprint(i))
		if _, err := ImportTileArtifact(b.Context(), source, target, &MBTilesArtifactOptions{BatchSize: 128, MaxMemoryBytes: 16 << 20}); err != nil {
			b.Fatal(err)
		}
		if err := os.RemoveAll(target); err != nil {
			b.Fatal(err)
		}
	}
}

func TestArtifactDiskReserveCannotWrapOrReduceRequirement(t *testing.T) {
	estimate := MBTilesResourceEstimate{EstimatedDisk: 10, AvailableDisk: 9}
	for _, reserve := range []int64{math.MaxInt64, -1} {
		opts := &MBTilesArtifactOptions{MinFreeBytes: reserve}
		if err := checkArtifactResourceBudget(estimate, opts, "tile import"); err == nil {
			t.Fatalf("allowed insufficient disk space with reserve %d", reserve)
		}
	}
	estimate.AvailableDisk = 12
	if err := checkArtifactResourceBudget(estimate, &MBTilesArtifactOptions{MinFreeBytes: 2}, "tile import"); err != nil {
		t.Fatalf("rejected exact disk budget: %v", err)
	}
}

func TestPublishArtifactRetainsRollbackOnConflict(t *testing.T) {
	parent := t.TempDir()
	target := filepath.Join(parent, "archive.ttiles")
	backup := target + ".rollback"
	build := filepath.Join(parent, "build")
	for _, dir := range []string{target, backup, build} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "marker"), []byte(filepath.Base(dir)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	assertMarker := func(dir, want string) {
		t.Helper()
		got, err := os.ReadFile(filepath.Join(dir, "marker"))
		if err != nil || string(got) != want {
			t.Fatalf("%s marker = %q, err = %v, want %q", dir, got, err, want)
		}
	}
	if err := publishArtifact(build, target, true); err == nil {
		t.Fatal("publication overwrote a pre-existing rollback")
	}
	assertMarker(backup, filepath.Base(backup))
	assertMarker(target, filepath.Base(target))

	if err := os.RemoveAll(backup); err != nil {
		t.Fatal(err)
	}
	if err := publishArtifact(filepath.Join(parent, "missing"), target, true); err == nil {
		t.Fatal("publication accepted a missing build")
	}
	assertMarker(target, filepath.Base(target))
	if _, err := os.Stat(backup); !os.IsNotExist(err) {
		t.Fatalf("rollback remains after restoration: %v", err)
	}

	if err := publishArtifact(build, target, true); err != nil {
		t.Fatal(err)
	}
	assertMarker(target, filepath.Base(build))
	if _, err := os.Stat(backup); !os.IsNotExist(err) {
		t.Fatalf("rollback remains after replacement: %v", err)
	}
}
