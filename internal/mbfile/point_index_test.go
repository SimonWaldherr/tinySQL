package mbfile

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"sync"
	"testing"
)

type measuredSource struct {
	pageSource
	reads, volume int64
}

func (s *measuredSource) ReadAt(buf []byte, off int64) (int, error) {
	n, err := s.pageSource.ReadAt(buf, off)
	s.reads++
	s.volume += int64(n)
	return n, err
}

func TestPointIndexBudget(t *testing.T) {
	if makePointIndex(16383, 512) != nil {
		t.Fatal("unexpected small archive index")
	}
	for _, size := range []int{512, 2048, 65536} {
		for _, pages := range []uint32{16384, 500000, 0xfffffffe} {
			n := len(makePointIndex(pages, size)) * ways
			if n == 0 || n > int(pages/256) || n*size > 24<<20 {
				t.Fatalf("size=%d pages=%d slots=%d", size, pages, n)
			}
		}
	}
}

func TestPointIndexCollisions(t *testing.T) {
	const size = 512
	const count = ways * 3
	raw := make([]byte, count*size)
	for i := 1; i < count; i++ {
		raw[i*size] = 10
		raw[(i+1)*size-1] = byte(i + 1)
	}
	raw[3*size] = 13 // table leaf: never retain image data
	raw[4*size] = 0  // malformed page
	src, err := os.CreateTemp(t.TempDir(), "index")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err := src.Write(raw); err != nil {
		t.Fatal(err)
	}
	scratch := make([]byte, 0, 65536)
	m := &measuredSource{pageSource: src}
	f := file{
		pageSource: m, size: size, pages: count,
		cache: make(pageCache, 1), points: make(pointIndex, 1), probe: &scratch,
	}
	lookup := func(f *file, id uint32) {
		t.Helper()
		n, err := f.node(t.Context(), id, true, f.probe)
		if err != nil || n.page[size-1] != byte(id) || cap(n.page) > size {
			t.Errorf("wrong page %d: %v", id, err)
		}
	}
	lookup(&f, 2)
	lookup(&f, 3)
	if _, err := f.node(t.Context(), 4, false, f.probe); err != nil {
		t.Fatal(err)
	}
	if _, err := f.node(t.Context(), 5, true, f.probe); !errors.Is(err, errCorrupt) {
		t.Fatal(err)
	}
	if f.points[0].lookup(4) != nil || f.points[0].lookup(5) != nil {
		t.Fatal("cached invalid page or image leaf")
	}
	lookup(&f, 3)
	if _, err := f.node(t.Context(), 3, false, f.probe); !errors.Is(err, errCorrupt) {
		t.Fatal("wrong tree accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.node(ctx, 3, true, f.probe); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled hit")
	}
	if m.reads != 4 {
		t.Fatalf("cached lookups returned to disk: got %d reads, want 4", m.reads)
	}
	f.pageSource = src // The measurement wrapper is single-threaded.
	var group sync.WaitGroup
	for i := range 8 {
		group.Go(func() {
			cursor := f
			cursor.probe = new([]byte)
			for j := range 256 {
				lookup(&cursor, uint32(6+(j+i)%(count-5)))
			}
		})
	}
	group.Wait()
}

func TestPointOverflowWindows(t *testing.T) {
	const size = 2048
	for _, jump := range []bool{false, true} {
		raw := make([]byte, 131*size)
		var want []byte
		for id := 2; id <= 130; id++ {
			p := raw[(id-1)*size : id*size]
			if id < 130 {
				be.PutUint32(p, uint32(id+1))
			}
			if jump && id == 2 {
				be.PutUint32(p, 4)
			}
			if jump && id == 3 {
				continue
			}
			p[4] = byte(id)
			want = append(want, p[4:]...)
		}
		src, err := os.CreateTemp(t.TempDir(), "image")
		if err != nil {
			t.Fatal(err)
		}
		defer src.Close()
		if _, err := src.Write(raw); err != nil {
			t.Fatal(err)
		}
		m := &measuredSource{pageSource: src}
		f := file{pageSource: m, size: size, pages: 131, points: make(pointIndex, 1), cache: make(pageCache, 1)}
		got := make([]byte, len(want))
		if err := f.readOverflow(t.Context(), 2, got); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("jump=%v: %v", jump, err)
		}
		reads := int64(2)
		if jump {
			reads = 6
		} // one large read, one link, four smaller windows
		if m.reads != reads || cap(f.window) > 256<<10 {
			t.Fatalf("jump=%v reads=%d capacity=%d", jump, m.reads, cap(f.window))
		}
	}
}

// Compare fresh and primed handles using the same batch of hits.
// Count file requests independently of the OS page cache.
func BenchmarkPointIndex(b *testing.B) {
	path := os.Getenv("MBTILES_BENCH_PATH")
	if path == "" {
		b.Skip("set MBTILES_BENCH_PATH to a large normalized archive")
	}
	r, err := Open(b.Context(), path)
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close()
	if len(r.points) == 0 {
		b.Fatal("requires a large WITHOUT ROWID map and integer image IDs")
	}
	type key [3]int
	// Reservoir sampling bounds setup memory even for country-scale archives.
	const limit = 16000
	rng := rand.New(rand.NewPCG(1234, 5678))
	var keys, overview []key
	seen := 0
	a := r.tiles.coords
	err = a.table.scan(b.Context(), r.db.newCursor(), prefixFilter{}, func(row record) error {
		var k key
		for j, i := range a.fields {
			k[j] = int(row[i].i)
		}
		seen++
		if len(keys) < limit {
			keys = append(keys, k)
		} else if pos := rng.IntN(seen); pos < limit {
			keys[pos] = k
		}
		if k[0] >= 5 && k[0] <= 10 && len(overview) < limit {
			overview = append(overview, k)
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	for _, batch := range []struct {
		name string
		keys []key
	}{{"random", keys}, {"overview", overview}} {
		if len(batch.keys) == 0 {
			continue
		}
		read := func(b *testing.B, r *Reader) {
			for _, k := range batch.keys {
				if _, ok, err := r.LookupTile(b.Context(), k[0], k[1], k[2]); err != nil || !ok {
					b.Fatalf("lookup failed: found=%v err=%v", ok, err)
				}
			}
		}
		for _, mode := range []string{"general", "indexed"} {
			open := func(b *testing.B) (*Reader, *measuredSource) {
				reader, err := Open(b.Context(), path)
				if err != nil {
					b.Fatal(err)
				}
				if mode == "general" {
					reader.points = nil
				}
				f := reader.db.f
				m := &measuredSource{pageSource: f.pageSource}
				f.pageSource = m
				return reader, m
			}
			b.Run(batch.name+"/"+mode+"/fresh", func(b *testing.B) {
				var reads, volume int64
				for b.Loop() {
					reader, m := open(b)
					read(b, reader)
					if err := reader.Close(); err != nil {
						b.Fatal(err)
					}
					reads += m.reads
					volume += m.volume
				}
				reportReads(b, reads, volume)
			})
			b.Run(batch.name+"/"+mode+"/reused", func(b *testing.B) {
				reader, m := open(b)
				defer reader.Close()
				read(b, reader)
				m.reads, m.volume = 0, 0
				for b.Loop() {
					read(b, reader)
				}
				reportReads(b, m.reads, m.volume)
			})
		}
	}
}

func reportReads(b *testing.B, reads, volume int64) {
	b.ReportMetric(float64(reads)/float64(b.N), "reads/pass")
	b.ReportMetric(float64(volume)/float64(b.N), "bytes/pass")
}
