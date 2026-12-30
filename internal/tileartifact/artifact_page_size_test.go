//go:build !js && !wasm && !baremetal

package tileartifact

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage/pager"
)

func TestNativeTileArtifactPageSize(t *testing.T) {
	for _, tt := range []struct {
		name        string
		first, next int
		want        uint32
	}{
		{"uniform", 4097, 4097, pager.MinPageSize},
		{"mixed", 4097, 5120, pager.DefaultPageSize},
		{"small", 900, 900, pager.DefaultPageSize},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixture := tileRangeFixture{
				{Z: 1, X: 0, Y: 0, Data: bytes.Repeat([]byte{27}, tt.first)},
				{Z: 1, X: 1, Y: 0, Data: bytes.Repeat([]byte{98}, tt.next)},
			}
			target := filepath.Join(t.TempDir(), "native.ttiles")
			if _, err := ImportTileArtifact(t.Context(), fixture, target, nil); err != nil {
				t.Fatal(err)
			}
			checkTileArtifactPageSize(t, target, tt.want, fixture)
		})
	}
}

func checkTileArtifactPageSize(t *testing.T, target string, want uint32, tiles tileRangeFixture) {
	t.Helper()
	info, err := pager.InspectSuperblock(filepath.Join(target, artifactPageFile))
	if err != nil {
		t.Fatal(err)
	}
	if info.PageSize != want {
		t.Fatalf("page size = %d, want %d", info.PageSize, want)
	}
	reader, err := OpenMBTilesReader(t.Context(), target, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for _, tile := range tiles {
		got, found, err := reader.LookupTile(t.Context(), tile.Z, tile.X, tile.Y)
		if err != nil || !found || !bytes.Equal(got, tile.Data) {
			t.Fatalf("tile %d/%d/%d: found=%v equal=%v err=%v", tile.Z, tile.X, tile.Y, found, bytes.Equal(got, tile.Data), err)
		}
	}
}

func BenchmarkMediumTileArtifactPoint(b *testing.B) {
	fixture := directTileFixture(2048, 2048, 4097)
	target := filepath.Join(b.TempDir(), "medium.ttiles")
	ctx := b.Context()
	opts := MBTilesArtifactOptions{Schema: MBTilesSchemaNormalized, BatchSize: 128, MaxMemoryBytes: 16 << 20}
	if _, err := ImportTileArtifact(ctx, fixture, target, &opts); err != nil {
		b.Fatal(err)
	}
	reader, err := OpenMBTilesReader(ctx, target, 32<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer reader.Close()
	for _, tile := range fixture {
		if _, found, err := reader.LookupTile(ctx, tile.Z, tile.X, tile.Y); err != nil || !found {
			b.Fatalf("warm tile %d/%d/%d: found=%v err=%v", tile.Z, tile.X, tile.Y, found, err)
		}
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i = (i + 73) % len(fixture) {
		tile := fixture[i]
		got, found, err := reader.LookupTile(ctx, tile.Z, tile.X, tile.Y)
		if err != nil || !found || !bytes.Equal(got, tile.Data) {
			b.Fatalf("tile %d/%d/%d: found=%v equal=%v err=%v", tile.Z, tile.X, tile.Y, found, bytes.Equal(got, tile.Data), err)
		}
	}
}
