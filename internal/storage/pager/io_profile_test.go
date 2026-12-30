package pager

import (
	"os"
	"path/filepath"
	"testing"
)

func TestIOProfileLimits(t *testing.T) {
	for _, tc := range []struct {
		profile       IOProfile
		start, maxRun int
	}{
		{IOProfileHDD, 128 << 10, 1 << 20},
		{IOProfileSSD, 64 << 10, 256 << 10},
		{IOProfileNVMe, 128 << 10, 512 << 10},
		{IOProfileNetwork, 256 << 10, 1 << 20},
	} {
		for size := MinPageSize; size <= MaxPageSize; size *= 2 {
			limits := profileLimits(tc.profile, size, 1024)
			if !limits.adaptive || limits.startPages != max(2, tc.start/size) || limits.scanPages*size != tc.maxRun || limits.tailPages != limits.scanPages || limits.writePages != limits.scanPages {
				t.Fatalf("profile %q, page size %d: %+v", tc.profile, size, limits)
			}
			for _, cache := range []int{1, 2, 7, 32, 500} {
				l := profileLimits(tc.profile, size, cache)
				if l.scanPages < 1 || l.startPages > l.scanPages || l.scanPages > max(1, cache/2) || l.writePages != l.scanPages {
					t.Fatalf("profile %q, page size %d, cache %d: %+v", tc.profile, size, cache, l)
				}
			}
		}
	}
	path := filepath.Join(t.TempDir(), "bad.db")
	if _, err := OpenPager(PagerConfig{DBPath: path, IOProfile: "unknown"}); err == nil {
		t.Fatal("accepted invalid profile")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("invalid profile created a file: %v", err)
	}
}

func TestIOProfileReadAhead(t *testing.T) {
	// Deliberately reopen without passing the stored page size.
	const count, size = 800, MinPageSize
	writer, first := stageCheckpointRun(t, PagerConfig{PageSize: size, ArtifactBuild: true}, count)
	if err := writer.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := OpenPager(PagerConfig{DBPath: writer.Path(), ReadOnly: true, IOProfile: IOProfileHDD, MaxCacheBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if p.PageSize() != size || !p.useReadAhead() {
		t.Fatalf("size=%d limits=%+v", p.PageSize(), p.limits)
	}
	w := pageReadWindow{highest: first}
	id := first + 1
	for _, bytes := range []int{128 << 10, 256 << 10, 512 << 10, 1 << 20} {
		before := p.CacheStats()
		for i := range bytes / size {
			buf, err := w.page(p, id)
			if err != nil || len(buf) != size || len(w.pages) != bytes {
				t.Fatalf("page %d, offset %d: window %d, err %v", id, i, len(w.pages), err)
			}
			id++
		}
		after := p.CacheStats()
		if after.ReadCalls-before.ReadCalls != 1 || after.PageReads-before.PageReads != int64(bytes/size) {
			t.Fatalf("unexpected reads before=%+v after=%+v", before, after)
		}
	}
	before := p.CacheStats()
	id += 50
	if buf, err := w.page(p, id); buf != nil || err != nil || p.CacheStats().ReadCalls != before.ReadCalls {
		t.Fatalf("a distant seek issued speculative I/O: %v", err)
	}
	if _, err := w.page(p, id+1); err != nil || len(w.pages) != 128<<10 {
		t.Fatalf("run did not restart small: %d bytes, %v", len(w.pages), err)
	}
	if _, err := w.page(p, id+2); err != nil {
		t.Fatal(err)
	}
	// Reaching the end of the run without consuming its middle does not
	// establish locality for a larger read.
	id += (128 << 10) / size
	if _, err := w.page(p, id); err != nil {
		t.Fatal(err)
	}
	if _, err := w.page(p, id+1); err != nil || len(w.pages) != 128<<10 {
		t.Fatalf("sparse reads grew the window to %d bytes: %v", len(w.pages), err)
	}
}
