package main

import (
	"os"
	"strconv"
	"testing"
)

// Use the same immutable input as the standalone RSS runs.
func BenchmarkZoom(b *testing.B) {
	path := os.Getenv("MBTILES_BENCH_PATH")
	if path == "" {
		b.Skip("set MBTILES_BENCH_PATH to the archive created with fixture.sql")
	}
	for _, z := range []int{4, 6, 7} {
		b.Run(strconv.Itoa(z), func(b *testing.B) {
			scan, closeReader, err := openReader(path, z)
			if err != nil {
				b.Fatal(err)
			}
			defer closeReader()
			b.ReportAllocs()
			for b.Loop() {
				var got result
				if err := scan(&got); err != nil {
					b.Fatal(err)
				}
				if got.count != 1<<(2*z) || got.bytes != 96*got.count {
					b.Fatalf("unexpected result %+v", got)
				}
			}
		})
	}
}

// BenchmarkParallelZoom reads a full overview through a single shared handle.
func BenchmarkParallelZoom(b *testing.B) {
	path := os.Getenv("MBTILES_BENCH_PATH")
	if path == "" {
		b.Skip("set MBTILES_BENCH_PATH to the archive created with fixture.sql")
	}
	scan, closeReader, err := openReader(path, 4)
	if err != nil {
		b.Fatal(err)
	}
	defer closeReader()
	var want result
	if err := scan(&want); err != nil || want.count != 256 {
		b.Fatalf("overview: %+v, %v", want, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			var got result
			if err := scan(&got); err != nil || got != want {
				b.Errorf("parallel overview: %+v, %v", got, err)
				return
			}
		}
	})
}
