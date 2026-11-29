//go:build !js && !wasm && !baremetal

package importer

import (
	"bytes"
	"path/filepath"
	"testing"
)

func BenchmarkValidateTileArtifact(b *testing.B) {
	payload := bytes.Repeat([]byte{123}, 900)
	fixture := make(tileRangeFixture, 8192)
	for i := range fixture {
		fixture[i] = TileArtifactTile{Z: 8, X: i / 256, Y: i % 256, Data: payload}
	}
	artifact := filepath.Join(b.TempDir(), "validation.ttiles")
	if _, err := ImportTileArtifact(b.Context(), fixture, artifact, &MBTilesArtifactOptions{MaxMemoryBytes: 32 << 20}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		// Always run the strict audit, as on the first open in a new process.
		if _, err := validateArtifact(b.Context(), artifact, false); err != nil {
			b.Fatal(err)
		}
	}
}
