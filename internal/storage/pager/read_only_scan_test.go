package pager

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func readOnlyScanPager(tb testing.TB, pageSize, count, capacity int) *Pager {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "scan.db")
	sb := NewSuperblock(uint32(pageSize))
	sb.PageCount, sb.NextPageID = uint64(count+1), PageID(count+1)
	file, err := os.Create(path)
	if err != nil {
		tb.Fatal(err)
	}
	if _, err := file.Write(MarshalSuperblock(sb, pageSize)); err != nil {
		tb.Fatal(err)
	}
	for i := 1; i <= count; i++ {
		page := NewPage(pageSize, PageTypeBTreeLeaf, PageID(i))
		SetPageCRC(page)
		if _, err := file.Write(page); err != nil {
			tb.Fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		tb.Fatal(err)
	}
	p, err := OpenPager(PagerConfig{DBPath: path, ReadOnly: true, MaxCachePages: capacity})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = p.Close() })
	return p
}

func readScanPage(tb testing.TB, p *Pager, id PageID) {
	buf, err := p.ReadPage(id)
	if err != nil {
		tb.Fatal(err)
	}
	if got := UnmarshalHeader(buf).ID; got != id {
		tb.Fatalf("read page %d, want %d", got, id)
	}
	p.UnpinPage(id)
}

func TestReadOnlyScanProtectsReusedPages(t *testing.T) {
	p := readOnlyScanPager(t, DefaultPageSize, 32, 8)
	read := func(start, end PageID) {
		for id := start; id <= end; id++ {
			readScanPage(t, p, id)
		}
	}
	read(1, 4)
	if p.pool.hotCount != 0 {
		t.Fatal("first reads promoted on unpin")
	}
	read(1, 4)
	read(5, 24)
	for id := PageID(1); id <= 4; id++ {
		if !p.pageCached(id) {
			t.Fatalf("scan evicted hot page %d", id)
		}
	}
	read(23, 23)
	if p.pool.hotCount != 4 || p.pool.pages[1].hot || !p.pool.pages[23].hot {
		t.Fatal("new hot page did not displace the oldest protected page")
	}
	// A new working set filling the entire cache must eventually fit,
	// even when all of the previously hot pages are now unused.
	for range 16 {
		read(25, 32)
	}
	before := p.CacheStats().PageReads
	read(25, 32)
	if stats := p.CacheStats(); stats.PageReads != before || stats.CachedPages != 8 {
		t.Fatalf("cache did not adapt to the new working set: %+v", stats)
	}
}

func TestReadOnlyScanFrameReuse(t *testing.T) {
	for _, size := range []int{DefaultPageSize, MaxPageSize} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			p := readOnlyScanPager(t, size, 4, 2)
			pinned, err := p.ReadPage(1)
			if err != nil {
				t.Fatal(err)
			}
			defer p.UnpinPage(1)
			readScanPage(t, p, 2)
			frame := p.pool.pages[2]
			buf := frame.buf
			for _, id := range []PageID{3, 4, 2} {
				readScanPage(t, p, id)
				if got := p.pool.pages[id]; got != frame || &got.buf[0] != &buf[0] {
					t.Fatal("miss allocated a new frame or page buffer")
				}
			}
			// A failed refill may have overwritten the victim. Neither
			// key can still own the frame, and the pinned page must survive.
			if _, err := p.ReadPage(5); err == nil {
				t.Fatal("read beyond EOF succeeded")
			}
			if len(p.pool.loads) != 0 || p.pageCached(2) || p.pageCached(5) {
				t.Fatal("failed refill left a pending or cached page")
			}
			readScanPage(t, p, 2)
			if UnmarshalHeader(pinned).ID != 1 {
				t.Fatal("reused a pinned frame")
			}
		})
	}
}

// Revisit a small working set between scans larger than the cache.
// Count pager reads independently of the OS file cache.
func BenchmarkReadOnlyScan(b *testing.B) {
	const hot, cold, capacity = 32, 256, 64
	for _, size := range []int{DefaultPageSize, 2 * DefaultPageSize} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			p := readOnlyScanPager(b, size, hot+cold, capacity)
			for id := PageID(hot + 1); id <= hot+cold; id++ {
				readScanPage(b, p, id)
			}
			for range 2 {
				for id := PageID(1); id <= hot; id++ {
					readScanPage(b, p, id)
				}
			}
			before := p.CacheStats().PageReads
			b.ReportAllocs()
			for b.Loop() {
				for id := PageID(hot + 1); id <= hot+cold; id++ {
					readScanPage(b, p, id)
				}
				for id := PageID(1); id <= hot; id++ {
					readScanPage(b, p, id)
				}
			}
			b.ReportMetric(float64(p.CacheStats().PageReads-before)/float64(b.N), "reads/op")
		})
	}
}
