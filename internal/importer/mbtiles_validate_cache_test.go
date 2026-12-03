//go:build !js && !wasm && !baremetal

package importer

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestTileArtifactCachedManifestIsPrivate(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "dataset.ttiles")
	fixture := tileRangeFixture{{Z: 0, Data: []byte("tile")}}
	provenance := map[string]any{"nested": []any{map[string]any{"label": "trusted"}}}
	if _, err := ImportTileArtifact(ctx, fixture, root, &MBTilesArtifactOptions{Provenance: provenance}); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenMBTilesReader(ctx, root, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	artifactValidationCache.Lock()
	fingerprint := artifactValidationCache.entries[root]
	artifactValidationCache.Unlock()
	if fingerprint.matchesKnownPaths(root) && reader.manifest != fingerprint.manifest {
		t.Fatal("reader did not reuse the audited manifest for an unchanged archive")
	}
	want := reader.Manifest()
	db, fromOpen, err := OpenMBTilesArtifact(ctx, root, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	fromValidation, err := ValidateMBTilesArtifact(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	artifactValidationCache.Lock()
	delete(artifactValidationCache.entries, root)
	artifactValidationCache.Unlock()
	fromFreshAudit, err := ValidateMBTilesArtifact(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	for _, manifest := range []*MBTilesArtifactManifest{reader.Manifest(), fromOpen, fromValidation, fromFreshAudit} {
		if !reflect.DeepEqual(manifest, want) {
			t.Fatalf("manifest differs from the original audit: %+v", manifest)
		}
		manifest.Provenance["nested"].([]any)[0].(map[string]any)["label"] = "edited"
		manifest.IndexConfig["coordinate_system"] = "edited"
		manifest.Tables[0].Columns[0] = "edited"
		manifest.Tables[0].Indexes[0].Columns[0] = "edited"
		clear(manifest.Checksums)
	}
	got, err := ValidateMBTilesArtifact(ctx, root)
	if err != nil || !reflect.DeepEqual(got, want) || !reflect.DeepEqual(reader.Manifest(), want) {
		t.Fatalf("returned manifest shared mutable state: %+v, %v", got, err)
	}

	path := filepath.Join(root, "manifest.json")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	replacement := filepath.Join(filepath.Dir(root), "replacement.json")
	if err := os.WriteFile(replacement, bytes.Replace(data, []byte(`"trusted"`), []byte(`"changed"`), 1), info.Mode().Perm()); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(replacement, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, path); err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateMBTilesArtifact(ctx, root); err == nil || !strings.Contains(err.Error(), "manifest checksum mismatch") {
		t.Fatalf("replaced manifest with the same size and mtime: got %v, want checksum error", err)
	}
}

func TestTileArtifactLargeManifestStaysCallerLocal(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "dataset.ttiles")
	fixture := tileRangeFixture{{Z: 0, Data: []byte("tile")}}
	note := strings.Repeat("x", int(maxCachedArtifactManifestBytes)+1)
	if _, err := ImportTileArtifact(ctx, fixture, root, &MBTilesArtifactOptions{Provenance: map[string]any{"note": note}}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		manifest, err := ValidateMBTilesArtifact(ctx, root)
		if err != nil || manifest.Provenance["note"] != note {
			t.Fatalf("large manifest did not retain its provenance: %v", err)
		}
	}
	artifactValidationCache.Lock()
	fingerprint := artifactValidationCache.entries[root]
	artifactValidationCache.Unlock()
	if fingerprint.files["manifest.json"] == nil || fingerprint.manifest != nil {
		t.Fatal("the audit should retain the inventory without the large manifest")
	}
}

func TestTileArtifactValidationWaitIsScopedAndInterruptible(t *testing.T) {
	root := t.TempDir()
	fingerprint := artifactValidationFingerprint{}
	first, err := beginArtifactValidation(t.Context(), root, fingerprint)
	if err != nil || first == nil {
		t.Fatalf("start first audit: %v", err)
	}
	defer finishArtifactValidation(root, first, fingerprint, false)

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	other := t.TempDir()
	pending, err := beginArtifactValidation(ctx, other, fingerprint)
	if err != nil || pending == nil {
		t.Fatalf("independent audit was blocked: %v", err)
	}
	finishArtifactValidation(other, pending, fingerprint, false)

	waiting, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer stop()
	if _, err := beginArtifactValidation(waiting, root, fingerprint); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting audit returned %v, want deadline exceeded", err)
	}
}

func TestTileArtifactParallelAuditRequiresChecksumsAndContents(t *testing.T) {
	previous := runtime.GOMAXPROCS(2)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "dataset.ttiles")
	fixture := make(tileRangeFixture, 256)
	payload := bytes.Repeat([]byte{123}, 80<<10)
	for i := range fixture {
		fixture[i] = TileArtifactTile{Z: 8, X: i, Data: payload}
	}
	built, err := ImportTileArtifact(ctx, fixture, root, &MBTilesArtifactOptions{BatchSize: 64, MinFreeBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	pagePath := filepath.Join(root, "database", "tinysql.pages")
	if info, err := os.Stat(pagePath); err != nil || info.Size() < parallelArtifactAuditMinBytes {
		t.Fatalf("fixture does not reach the parallel audit threshold: %v, %v", info, err)
	}
	if _, err := validateArtifact(ctx, root, auditPrivateBuild); err != nil {
		t.Fatalf("fresh audit of valid archive: %v", err)
	}

	manifest := built.Manifest
	path := filepath.Join(root, "manifest.json")
	const digestKey = "tile_digest_sha256"
	originalDigest := manifest.IndexConfig[digestKey]
	writeDigest := func(digest any) {
		t.Helper()
		manifest.IndexConfig[digestKey] = digest
		if err := writeJSONFile(path, manifest); err != nil {
			t.Fatal(err)
		}
		if err := writeChecksumsFile(ctx, root, manifest.Checksums); err != nil {
			t.Fatal(err)
		}
	}
	writeDigest(strings.Repeat("0", 64))
	if _, err := ValidateMBTilesArtifact(ctx, root); err == nil || !strings.Contains(err.Error(), "tile digest mismatch") {
		t.Fatalf("archive with valid file checksums and wrong tile digest: %v", err)
	}

	file, err := os.OpenFile(pagePath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var first [1]byte
	if _, err := file.ReadAt(first[:], 0); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{first[0] ^ 0xff}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateMBTilesArtifact(ctx, root); err == nil || !strings.Contains(err.Error(), "checksum mismatch for database/tinysql.pages") {
		t.Fatalf("archive with a bad page checksum and tile digest: %v", err)
	}
	if _, err := file.WriteAt(first[:], 0); err != nil {
		t.Fatal(err)
	}
	writeDigest(originalDigest)
	if _, err := ValidateMBTilesArtifact(ctx, root); err != nil {
		t.Fatalf("audit after repairing the archive: %v", err)
	}
	manifestBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := auditArtifactFiles(ctx, root, manifest, manifestBytes); !errors.Is(err, context.Canceled) {
		t.Fatalf("parallel audit with canceled context: %v", err)
	}
}

func TestTileArtifactValidationCacheRejectsChangedFiles(t *testing.T) {
	target := filepath.Join(t.TempDir(), "dataset.ttiles")
	fixture := tileRangeFixture{{Z: 0, Data: []byte("tile")}}
	ctx := t.Context()
	if _, err := ImportTileArtifact(ctx, fixture, target, &MBTilesArtifactOptions{MaxMemoryBytes: 16 << 20}); err != nil {
		t.Fatal(err)
	}
	fingerprint, err := artifactFingerprint(target)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := beginArtifactValidation(ctx, target, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	if pending != nil {
		finishArtifactValidation(target, pending, fingerprint, false)
		t.Fatal("published archive did not retain its import audit")
	}
	if _, err := ValidateMBTilesArtifact(ctx, target); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ValidateMBTilesArtifact(cancelled, target); !errors.Is(err, context.Canceled) {
		t.Fatalf("cached validation with cancelled context = %v", err)
	}
	if stamp, ok := artifactChangeTime(fingerprint.directories["indexes"]); ok && stamp.nanoseconds != 0 {
		if !fingerprint.matchesKnownPaths(target) {
			t.Fatal("complete unchanged inventory did not match")
		}
	}
	t.Run("added data file", func(t *testing.T) {
		indexes := filepath.Join(target, "indexes")
		info, err := os.Stat(indexes)
		if err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(indexes, "extra")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(dir); err != nil {
				t.Error(err)
			}
		})
		if err := os.WriteFile(filepath.Join(dir, "added"), []byte("extra"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(indexes, info.ModTime(), info.ModTime()); err != nil {
			t.Fatal(err)
		}
		if _, err := ValidateMBTilesArtifact(ctx, target); err == nil || !strings.Contains(err.Error(), "not checksummed") {
			t.Fatalf("unlisted nested file: got %v, want checksum error", err)
		}
	})
	if _, err := ValidateMBTilesArtifact(ctx, target); err != nil {
		t.Fatalf("validation after removing the extra file: %v", err)
	}

	pageFile := filepath.Join(target, "database", "tinysql.pages")
	info, err := os.Stat(pageFile)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(pageFile)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("in-place edit", func(t *testing.T) {
		before, ok := artifactChangeTime(info)
		if !ok {
			t.Skip("filesystem change times are unavailable")
		}
		altered := append([]byte(nil), data...)
		altered[len(altered)-1] ^= 0xff
		t.Cleanup(func() {
			if err := os.WriteFile(pageFile, data, info.Mode().Perm()); err != nil {
				t.Error(err)
			}
		})
		if err := os.WriteFile(pageFile, altered, info.Mode().Perm()); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(pageFile, info.ModTime(), info.ModTime()); err != nil {
			t.Fatal(err)
		}
		changed, err := os.Stat(pageFile)
		if err != nil {
			t.Fatal(err)
		}
		if after, ok := artifactChangeTime(changed); !ok || after == before {
			t.Skip("filesystem change times did not distinguish the edit")
		}
		if _, err := ValidateMBTilesArtifact(ctx, target); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("changed data with restored mtime: got %v, want checksum error", err)
		}
	})
	if _, err := ValidateMBTilesArtifact(ctx, target); err != nil {
		t.Fatalf("validation after restoring the page file: %v", err)
	}
	info, err = os.Stat(pageFile)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	replacement := filepath.Join(filepath.Dir(target), "replacement.pages")
	if err := os.WriteFile(replacement, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(replacement, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, pageFile); err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateMBTilesArtifact(ctx, target); err == nil {
		t.Fatal("a replacement with the same size and modification time passed validation")
	}
}
