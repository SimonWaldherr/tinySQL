package tinytiles

import (
	"bytes"
	"context"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"

	tiles "github.com/SimonWaldherr/tinySQL/tiles"
)

const readerPoolBenchmarkTiles = 4093

type readerPoolTileSource struct{ data []byte }

func (s readerPoolTileSource) Info(context.Context) (tiles.SourceInfo, error) {
	return tiles.SourceInfo{Name: "reader-pool.fixture", TileCount: readerPoolBenchmarkTiles,
		TileBytes: int64(len(s.data) * readerPoolBenchmarkTiles), MaxTileBytes: int64(len(s.data))}, nil
}

func (s readerPoolTileSource) ScanTiles(ctx context.Context, visit func(tiles.Tile) error) error {
	for i := range readerPoolBenchmarkTiles {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(tiles.Tile{Key: readerPoolTileKey(i), Data: s.data}); err != nil {
			return err
		}
	}
	return nil
}

func readerPoolTileKey(i int) tiles.Key { return tiles.Key{Z: 12, X: i / 64, Y: i % 64} }

func BenchmarkDatasetOpenPool(b *testing.B) {
	path := filepath.Join(b.TempDir(), "readers.ttiles")
	if _, err := tiles.ImportTiles(b.Context(), readerPoolTileSource{data: bytes.Repeat([]byte{123}, 900)}, path, nil); err != nil {
		b.Fatal(err)
	}
	for _, tt := range []struct {
		name    string
		readers int
	}{
		{"one_reader", 1},
		{"eight_readers", 8},
	} {
		b.Run(tt.name, func(b *testing.B) {
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				dataset, err := Open(ctx, path, OpenOptions{Readers: tt.readers})
				if err != nil {
					b.Fatal(err)
				}
				if err := dataset.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDatasetReaderPool(b *testing.B) {
	data := bytes.Repeat([]byte{123}, 900)
	path := filepath.Join(b.TempDir(), "readers.ttiles")
	if _, err := tiles.ImportTiles(b.Context(), readerPoolTileSource{data: data}, path, nil); err != nil {
		b.Fatal(err)
	}
	for _, tt := range []struct {
		name    string
		readers int
	}{
		{"serial/1", 1},
		{"serial/8", 8},
	} {
		b.Run(tt.name, func(b *testing.B) {
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			ctx := b.Context()
			dataset, err := Open(ctx, path, OpenOptions{Readers: tt.readers})
			if err != nil {
				b.Fatal(err)
			}
			defer dataset.Close()
			read := func(i int) {
				key := readerPoolTileKey(i % readerPoolBenchmarkTiles)
				tile, found, err := dataset.LookupTMS(ctx, key)
				if err != nil || !found || !bytes.Equal(tile.Data, data) {
					b.Fatalf("lookup %v: found=%t err=%v", key, found, err)
				}
			}
			// The working set has an odd number of tiles, so eight passes
			// visit each tile on every reader in a rotating pool.
			for i := range tt.readers * readerPoolBenchmarkTiles {
				read(i)
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			b.ReportAllocs()
			for i := 0; b.Loop(); i += 73 {
				read(i)
			}
			b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc))/1024, "live-KiB")
		})
	}
	b.Run("parallel/8", func(b *testing.B) { benchmarkParallelReaderPool(b, path, data, 1) })
	b.Run("oversubscribed/8", func(b *testing.B) { benchmarkParallelReaderPool(b, path, data, 2) })
}

func benchmarkParallelReaderPool(b *testing.B, path string, data []byte, parallelism int) {
	const readers = 8
	ctx := b.Context()
	dataset, err := Open(ctx, path, OpenOptions{Readers: readers})
	if err != nil {
		b.Fatal(err)
	}
	defer dataset.Close()
	var borrowed [readers]tiles.Reader
	for i := range borrowed {
		reader, err := dataset.acquire(ctx)
		if err != nil {
			b.Fatal(err)
		}
		borrowed[i] = reader
		for j := range readerPoolBenchmarkTiles {
			if _, found, err := reader.Lookup(ctx, readerPoolTileKey(j)); err != nil || !found {
				b.Errorf("warm lookup %d: found=%t err=%v", j, found, err)
			}
		}
	}
	for _, reader := range borrowed {
		dataset.release(reader)
	}
	b.SetParallelism(parallelism)
	b.ReportAllocs()
	b.ResetTimer()
	var start atomic.Uint64
	b.RunParallel(func(p *testing.PB) {
		i := int(start.Add(137))
		for p.Next() {
			key := readerPoolTileKey(i % readerPoolBenchmarkTiles)
			tile, found, err := dataset.LookupTMS(ctx, key)
			if err != nil || !found || !bytes.Equal(tile.Data, data) {
				b.Errorf("lookup %v: found=%t err=%v", key, found, err)
				return
			}
			i += 73
		}
	})
	b.StopTimer()
}
