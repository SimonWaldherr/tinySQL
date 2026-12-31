// Command zoomrss runs one reader per process for external peak RSS measurements.
package main

import (
	"flag"
	"fmt"
	"log"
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
	n := flag.Int("n", 100, "timed scans")
	flag.Parse()
	if flag.NArg() != 1 || *n < 1 {
		log.Fatal("usage: zoomrss [-zoom Z] [-n N] archive.mbtiles")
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
