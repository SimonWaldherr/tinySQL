//go:build !js && !wasm && !baremetal

package tileartifact

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDirectTileArtifactSharesImagesAcrossBatches(t *testing.T) {
	const distinct = 257
	source := directTileFixture(distinct*2, distinct, 8193)
	// Put a duplicate in the first batch and reverse coordinate order. The
	// remaining images span multiple index pages and batches.
	source[1].Data, source[distinct].Data = source[distinct].Data, source[1].Data
	for i := range source {
		key := len(source) - 1 - i
		source[i].X, source[i].Y = key/256, key%256
	}
	ctx := context.Background()
	root := t.TempDir()
	opts := MBTilesArtifactOptions{Schema: MBTilesSchemaFlat, BatchSize: 13, MaxMemoryBytes: 16 << 20}
	flat, err := ImportTileArtifact(ctx, source, filepath.Join(root, "flat.ttiles"), &opts)
	if err != nil {
		t.Fatal(err)
	}
	opts.Schema = MBTilesSchemaNormalized
	var lastBatch MBTilesProgress
	opts.Progress = func(p MBTilesProgress) {
		if p.Phase == "import" {
			lastBatch = p
		}
	}
	normalized, err := ImportTileArtifact(ctx, source, filepath.Join(root, "normalized.ttiles"), &opts)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := normalized.Manifest.IndexConfig["tile_digest_sha256"], flat.Manifest.IndexConfig["tile_digest_sha256"]; got != want {
		t.Fatalf("logical tile digest = %v, want %v", got, want)
	}
	tables := normalized.Manifest.Tables
	if tables[1].Name != "map" || tables[1].Rows != int64(len(source)) || tables[2].Name != "images" || tables[2].Rows != distinct {
		t.Fatalf("normalized table counts = %+v", tables)
	}
	if normalized.Estimate.ImageRows != int64(len(source)) {
		t.Fatalf("preflight image estimate = %d, want %d", normalized.Estimate.ImageRows, len(source))
	}
	if lastBatch.RowsWritten != int64(len(source)) || lastBatch.BytesRead != 8193*int64(len(source)) || lastBatch.BytesWritten != 8193*distinct {
		t.Fatalf("final import batch = %+v", lastBatch)
	}
	reader, err := OpenMBTilesReader(ctx, normalized.ArtifactPath, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for _, tile := range source {
		got, found, err := reader.LookupTile(ctx, tile.Z, tile.X, tile.Y)
		if err != nil || !found || !bytes.Equal(got, tile.Data) {
			t.Fatalf("tile %d/%d/%d: found=%v equal=%v err=%v", tile.Z, tile.X, tile.Y, found, bytes.Equal(got, tile.Data), err)
		}
		got[0] ^= 0xff // A later reference to this image must see the stored bytes.
	}
}

func TestDirectTileArtifactRejectsUnderreportedBytes(t *testing.T) {
	for _, tc := range []struct {
		maxBytes, totalBytes int64
	}{{2, 8}, {4, 6}} {
		source := tileFixtureWithDeclaredSize{
			tileRangeFixture: directTileFixture(2, 1, 4),
			info: TileArtifactInfo{
				TileCount: 2, MaxTileBytes: tc.maxBytes, TileBytes: tc.totalBytes,
			},
		}
		root := t.TempDir()
		opts := MBTilesArtifactOptions{Schema: MBTilesSchemaNormalized, BatchSize: 1, MaxMemoryBytes: 8 << 20}
		_, err := ImportTileArtifact(context.Background(), source, filepath.Join(root, "archive.ttiles"), &opts)
		if err == nil || !strings.Contains(err.Error(), "exceeded declared byte counts") {
			t.Fatalf("import error = %v for %+v", err, tc)
		}
		entries, err := os.ReadDir(root)
		if err != nil || len(entries) != 0 {
			t.Fatalf("failed import left files: %v, %v", entries, err)
		}
	}
}

type tileFixtureWithDeclaredSize struct {
	tileRangeFixture
	info TileArtifactInfo
}

func (s tileFixtureWithDeclaredSize) Info(context.Context) (TileArtifactInfo, error) {
	return s.info, nil
}

func BenchmarkDirectTileArtifactLayout(b *testing.B) {
	const tiles = 2048
	for _, fixture := range []struct {
		name     string
		distinct int
	}{{"shared", 32}, {"distinct", tiles}} {
		source := directTileFixture(tiles, fixture.distinct, 4097)
		for _, schema := range []MBTilesArtifactSchema{MBTilesSchemaFlat, MBTilesSchemaNormalized} {
			b.Run(fixture.name+"/"+string(schema), func(b *testing.B) {
				opts := MBTilesArtifactOptions{Schema: schema, BatchSize: 128, MaxMemoryBytes: 16 << 20}
				target := filepath.Join(b.TempDir(), "archive.ttiles")
				var size int64
				b.ReportAllocs()
				for b.Loop() {
					if _, err := ImportTileArtifact(b.Context(), source, target, &opts); err != nil {
						b.Fatal(err)
					}
					info, err := os.Stat(filepath.Join(target, artifactPageFile))
					if err != nil {
						b.Fatal(err)
					}
					size = info.Size()
					if err := os.RemoveAll(target); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(size), "pager-B")
			})
		}
	}
}

func directTileFixture(count, distinct, size int) tileRangeFixture {
	payloads := make([][]byte, distinct)
	for i := range payloads {
		data := make([]byte, size)
		binary.BigEndian.PutUint32(data, uint32(i))
		payloads[i] = data
	}
	source := make(tileRangeFixture, count)
	for i := range source {
		source[i] = TileArtifactTile{Z: 8, X: i / 256, Y: i % 256, Data: payloads[i%distinct]}
	}
	return source
}
