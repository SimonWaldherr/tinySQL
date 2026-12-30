//go:build !js && !wasm && !baremetal

package tileartifact

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

type tileRangeFixture []TileArtifactTile

func (f tileRangeFixture) Info(context.Context) (TileArtifactInfo, error) {
	info := TileArtifactInfo{Name: "sparse", TileCount: int64(len(f)), Metadata: map[string]string{"name": "sparse", "format": "png"}}
	for _, tile := range f {
		info.TileBytes += int64(len(tile.Data))
		info.MaxTileBytes = max(info.MaxTileBytes, int64(len(tile.Data)))
	}
	return info, nil
}

func (f tileRangeFixture) ScanTiles(_ context.Context, emit func(TileArtifactTile) error) error {
	for _, tile := range f {
		if err := emit(tile); err != nil {
			return err
		}
	}
	return nil
}

func newTileRangeReader(tb testing.TB, fixture tileRangeFixture) *MBTilesReader {
	tb.Helper()
	ctx := context.Background()
	target := filepath.Join(tb.TempDir(), "sparse.ttiles")
	if _, err := ImportTileArtifact(ctx, fixture, target, &MBTilesArtifactOptions{MaxMemoryBytes: 16 << 20}); err != nil {
		tb.Fatal(err)
	}
	reader, err := OpenMBTilesReader(ctx, target, 4<<20)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = reader.Close() })
	return reader
}

func TestSparseTileRange(t *testing.T) {
	large := bytes.Repeat([]byte{123}, 8193)
	fixture := tileRangeFixture{{Z: 29, X: 0, Y: 10, Data: large}}
	// Several full index leaves contain keys excluded by the rectangle's Y bounds.
	for y := 0; y < 1500; y++ {
		fixture = append(fixture, TileArtifactTile{Z: 30, X: 10, Y: y, Data: []byte{1}})
	}
	fixture = append(fixture,
		TileArtifactTile{Z: 30, X: 1 << 28, Y: 9, Data: []byte{2}},
		TileArtifactTile{Z: 30, X: 1 << 28, Y: 10, Data: large},
		TileArtifactTile{Z: 30, X: 1 << 28, Y: 11, Data: []byte{}},
		TileArtifactTile{Z: 30, X: 1<<30 - 1, Y: 11, Data: []byte{3}},
	)
	reader := newTileRangeReader(t, fixture)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var keys [][2]int
	var payloads [][]byte
	if err := reader.ScanTileRange(ctx, 30, 0, 1<<30-1, 10, 11, func(z, x, y int, data []byte) bool {
		if z != 30 {
			t.Errorf("zoom = %d", z)
		}
		keys = append(keys, [2]int{x, y})
		payloads = append(payloads, data)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	want := [][2]int{{10, 10}, {10, 11}, {1 << 28, 10}, {1 << 28, 11}, {1<<30 - 1, 11}}
	if !slices.Equal(keys, want) {
		t.Fatalf("range = %v, want %v", keys, want)
	}
	if !bytes.Equal(payloads[2], large) || len(payloads[3]) != 0 || !bytes.Equal(payloads[4], []byte{3}) {
		t.Fatal("retained payloads differ")
	}
	calls := 0
	if err := reader.ScanTileRange(ctx, 30, 0, 1<<30-1, 10, 11, func(_, _, _ int, _ []byte) bool {
		calls++
		return false
	}); err != nil || calls != 1 {
		t.Fatalf("stop after first callback: calls=%d, err=%v", calls, err)
	}

	cancelled, stop := context.WithCancel(ctx)
	if err := reader.ScanTileRange(cancelled, 30, 0, 1<<30-1, 10, 11, func(_, _, _ int, _ []byte) bool {
		stop()
		return true
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled range error = %v", err)
	}
}

func sparseTileRangeBenchmarkFixture(payload []byte) tileRangeFixture {
	var fixture tileRangeFixture
	for x := 0; x < 4096; x += 128 {
		for y := 0; y < 32; y++ {
			fixture = append(fixture, TileArtifactTile{Z: 12, X: x, Y: y, Data: payload})
		}
	}
	return fixture
}

func BenchmarkSparseTileRange(b *testing.B) {
	payload := bytes.Repeat([]byte{123}, 900)
	fixture := sparseTileRangeBenchmarkFixture(payload)
	reader := newTileRangeReader(b, fixture)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		count := 0
		err := reader.ScanTileRange(ctx, 12, 0, 4095, 10, 11, func(_, _, _ int, data []byte) bool {
			if !bytes.Equal(data, payload) {
				b.Fatalf("payload does not match (%d bytes)", len(data))
			}
			count++
			return true
		})
		if err != nil || count != 64 {
			b.Fatalf("range: count=%d, err=%v", count, err)
		}
	}
}

func BenchmarkSmallFlatTileRange(b *testing.B) {
	const zoom, startX, startY = 12, 1024, 3072
	payload := bytes.Repeat([]byte{123}, 900)
	var fixture tileRangeFixture
	for x := range 16 {
		for y := range 16 {
			fixture = append(fixture, TileArtifactTile{Z: zoom, X: startX + x, Y: startY + y, Data: payload})
		}
	}
	for x := 16; x < 32; x += 2 {
		for y := 0; y < 16; y += 2 {
			fixture = append(fixture, TileArtifactTile{Z: zoom, X: startX + x, Y: startY + y, Data: payload})
		}
	}
	reader := newTileRangeReader(b, fixture)
	for _, window := range []struct {
		name         string
		xMin, width  int
		yMin, height int
		count        int
	}{
		{"1x1", 4, 1, 4, 1, 1},
		{"2x1", 4, 2, 4, 1, 2},
		{"1x2", 4, 1, 4, 2, 2},
		{"2x2", 4, 2, 4, 2, 4},
		{"4x4", 4, 4, 4, 4, 16},
		{"8x8", 4, 8, 4, 8, 64},
		{"sparse8x8", 16, 8, 4, 8, 16},
		{"empty8x8", 32, 8, 4, 8, 0},
	} {
		b.Run(window.name, func(b *testing.B) {
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				count := 0
				x, y := startX+window.xMin, startY+window.yMin
				err := reader.ScanTileRange(ctx, zoom, x, x+window.width-1, y, y+window.height-1, func(_, _, _ int, data []byte) bool {
					if !bytes.Equal(data, payload) {
						b.Fatalf("payload does not match (%d bytes)", len(data))
					}
					count++
					return true
				})
				if err != nil || count != window.count {
					b.Fatalf("range: count=%d, err=%v", count, err)
				}
			}
		})
	}
}
