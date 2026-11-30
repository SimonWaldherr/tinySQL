//go:build !js && !wasm && !baremetal

package importer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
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

func TestTileArtifactValidationCacheRejectsReplacedFile(t *testing.T) {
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

	pageFile := filepath.Join(target, "database", "tinysql.pages")
	info, err := os.Stat(pageFile)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(pageFile)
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
