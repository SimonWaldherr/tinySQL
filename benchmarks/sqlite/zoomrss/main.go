// Command zoomrss runs one reader per process for external peak RSS measurements.
package main

import (
	"flag"
	"fmt"
	"log"
	"sync"
	"time"
)

type result struct{ count, bytes, sum int64 }

func (r *result) add(z, x, y int, data []byte) error {
	r.count++
	r.bytes += int64(len(data))
	r.sum += int64(z*31 + x*17 + y)
	if len(data) > 0 {
		r.sum += int64(data[0])
	}
	return nil
}

func main() {
	z := flag.Int("zoom", 4, "zoom level")
	n := flag.Int("n", 100, "total timed scans or point lookups")
	workers := flag.Int("workers", 0, "concurrent point lookup workers (0 runs serial zoom scans)")
	dedicated := flag.Bool("dedicated", false, "open a separate point reader per worker")
	flag.Parse()
	if flag.NArg() != 1 || *n < 1 || *workers < 0 || *workers > *n || (*dedicated && *workers == 0) {
		log.Fatal("usage: zoomrss [-zoom Z] [-n N] [-workers W [-dedicated]] archive.mbtiles")
	}
	if *workers > 0 {
		if *z != 4 && *z != 6 && *z != 7 {
			log.Fatal("point mode requires fixture zoom 4, 6 or 7")
		}
		runPoints(flag.Arg(0), *z, *workers, *n, *dedicated)
		return
	}
	scan, closeReader, err := openReader(flag.Arg(0), *z)
	if err != nil {
		log.Fatal(err)
	}
	defer closeReader()
	var want result
	if err := scan(&want); err != nil {
		log.Fatal(err)
	}
	if want.count == 0 {
		log.Fatal("no tiles")
	}
	start := time.Now()
	for range *n {
		var got result
		if err := scan(&got); err != nil {
			log.Fatal(err)
		}
		if got != want {
			log.Fatalf("inconsistent results: %v vs %v", got, want)
		}
	}
	fmt.Printf("zoom=%d tiles=%d bytes=%d checksum=%d ns/scan=%d\n", *z, want.count, want.bytes, want.sum, time.Since(start).Nanoseconds()/int64(*n))
}

// All worker counts visit the same permutation of the complete zoom level.
// Each reader returns owned bytes, including when several workers hit one page.
func runPoints(path string, z, workers, n int, dedicated bool) {
	handles := 1
	if dedicated {
		handles = workers
	}
	lookups := make([]func(int, int, int) ([]byte, error), handles)
	for i := range handles {
		lookup, closeReader, err := openPoints(path, workers/handles)
		if err != nil {
			log.Fatal(err)
		}
		defer closeReader()
		lookups[i] = lookup
	}
	width := 1 << z
	run := func(count int) int64 {
		var wg sync.WaitGroup
		sums := make([]int64, workers)
		for worker := range workers {
			wg.Go(func() {
				lookup := lookups[worker%handles]
				var sum int64
				for i := worker; i < count; i += workers {
					k := (i % (width * width) * 1543) % (width * width)
					x, y := k/width, k%width
					data, err := lookup(z, x, y)
					if err != nil || len(data) != 96 {
						log.Fatalf("point %d/%d/%d: %d bytes, err=%v", z, x, y, len(data), err)
					}
					sum += int64(len(data)) + int64(data[0])
				}
				sums[worker] = sum
			})
		}
		wg.Wait()
		var total int64
		for _, s := range sums {
			total += s
		}
		return total
	}
	run(width * width)
	start := time.Now()
	sum := run(n)
	elapsed := time.Since(start)
	fmt.Printf("zoom=%d workers=%d handles=%d queries=%d checksum=%d queries/s=%.0f\n", z, workers, handles, n, sum, float64(n)/elapsed.Seconds())
}
