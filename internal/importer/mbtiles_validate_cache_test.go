//go:build !js && !wasm && !baremetal

package importer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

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
