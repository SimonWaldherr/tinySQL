package pager

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func stagePrivateArtifactPages(tb testing.TB, path string, cachePages, pageCount int) (*Pager, PageID) {
	tb.Helper()
	p, err := OpenPager(PagerConfig{DBPath: path, MaxCachePages: cachePages, ArtifactBuild: true})
	if err != nil {
		tb.Fatal(err)
	}
	txID, err := p.BeginTx()
	if err != nil {
		tb.Fatal(err)
	}
	var first PageID
	for i := range pageCount {
		id, buf := p.AllocPage()
		page := InitOverflowPage(buf, id)
		if err := page.SetData([]byte{byte(i), byte(i >> 8)}); err != nil {
			tb.Fatal(err)
		}
		if err := p.writeTreePage(txID, id, buf); err != nil {
			tb.Fatal(err)
		}
		if i == 0 {
			first = id // Keep one frame pinned during checkpoint.
		} else {
			p.UnpinPage(id)
		}
	}
	if err := p.CommitTx(txID); err != nil {
		tb.Fatal(err)
	}
	return p, first
}

func TestArtifactCheckpointTrimsCleanPages(t *testing.T) {
	const cachePages, pageCount = 4, 33
	path := filepath.Join(t.TempDir(), "trim.pages")
	p, first := stagePrivateArtifactPages(t, path, cachePages, pageCount)
	t.Cleanup(func() { _ = p.Close() })
	if got := p.CacheStats().CachedPages; got != pageCount {
		t.Fatalf("cached dirty pages before checkpoint = %d, want %d", got, pageCount)
	}
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	stats := p.CacheStats()
	if stats.CachedPages != cachePages || stats.PinnedPages != 1 || !p.pageCached(first) {
		t.Fatalf("checkpoint failed to retain the pinned page within budget: %+v", stats)
	}
	if p.pageCached(first+1) || !p.pageCached(first+PageID(pageCount-1)) {
		t.Fatal("checkpoint did not evict in LRU order")
	}
	p.UnpinPage(first)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenPager(PagerConfig{DBPath: path, MaxCachePages: cachePages, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for i := range pageCount {
		id := first + PageID(i)
		buf, err := reader.ReadPage(id)
		if err != nil {
			t.Fatal(err)
		}
		data := WrapOverflowPage(buf).Data()
		if len(data) != 2 || data[0] != byte(i) || data[1] != byte(i>>8) {
			t.Fatalf("page %d data = %v", id, data)
		}
		reader.UnpinPage(id)
	}
}

func TestArtifactAllocReusesCleanUnpinnedFrame(t *testing.T) {
	const cachePages = 2
	path := filepath.Join(t.TempDir(), "reused.pages")
	p, first := stagePrivateArtifactPages(t, path, cachePages, cachePages)
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	second := first + 1
	oldBuffer := &p.pool.pages[second].buf[0]
	txID, err := p.BeginTx()
	if err != nil {
		t.Fatal(err)
	}
	third, buf := p.AllocPage()
	if &buf[0] != oldBuffer || p.pageCached(second) || !p.pageCached(first) {
		t.Fatal("allocation did not reuse the unpinned frame while retaining the pinned page")
	}
	if bytes.Count(buf, []byte{0}) != len(buf) {
		t.Fatal("reused allocation was not zeroed")
	}
	if err := InitOverflowPage(buf, third).SetData([]byte{9, 8}); err != nil {
		t.Fatal(err)
	}
	if err := p.writeTreePage(txID, third, buf); err != nil {
		t.Fatal(err)
	}
	p.UnpinPage(third)
	p.UnpinPage(first)
	if err := p.CommitTx(txID); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	reader, err := OpenPager(PagerConfig{DBPath: path, MaxCachePages: cachePages, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for i, want := range [][]byte{{0, 0}, {1, 0}, {9, 8}} {
		id := first + PageID(i)
		buf, err := reader.ReadPage(id)
		if err != nil {
			t.Fatal(err)
		}
		if data := WrapOverflowPage(buf).Data(); !bytes.Equal(data, want) {
			t.Fatalf("page %d data = %v, want %v", id, data, want)
		}
		reader.UnpinPage(id)
	}
}

func TestArtifactOverflowRunsRemainReadableAcrossFlush(t *testing.T) {
	path := filepath.Join(t.TempDir(), "overflow.pages")
	p, err := OpenPager(PagerConfig{DBPath: path, MaxCachePages: 4, ArtifactBuild: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })

	large := make([]byte, artifactOverflowRunBytes+171)
	for i := range large {
		large[i] = byte(i % 251)
	}
	first, err := p.writeArtifactOverflow(large)
	if err != nil {
		t.Fatal(err)
	}
	beforeGap := []byte("page pinned while its write buffer is reused")
	second, err := p.writeArtifactOverflow(beforeGap)
	if err != nil {
		t.Fatal(err)
	}
	if got := p.CacheStats().CachedPages; got != 0 {
		t.Fatalf("overflow writer cached %d frames, want 0", got)
	}
	pinned, err := p.ReadPage(second)
	if err != nil {
		t.Fatal(err)
	}
	id, page := p.AllocPage()
	InitBTreePage(page, id, true)
	if err := p.writeTreePage(0, id, page); err != nil {
		t.Fatal(err)
	}
	p.UnpinPage(id)
	afterGap := []byte("new run after an ordinary page allocation")
	third, err := p.writeArtifactOverflow(afterGap)
	if err != nil {
		t.Fatal(err)
	}
	if got := WrapOverflowPage(pinned).Data(); !bytes.Equal(got, beforeGap) {
		t.Fatalf("pinned page changed to %q while flushing", got)
	}
	p.UnpinPage(second)

	verify := func(p *Pager) {
		t.Helper()
		tree := NewBTree(p, id)
		for _, record := range []struct {
			head PageID
			data []byte
		}{{first, large}, {second, beforeGap}, {third, afterGap}} {
			got, err := tree.readOverflow(record.head, uint32(len(record.data)), nil, nil)
			if err != nil || !bytes.Equal(got, record.data) {
				t.Fatalf("overflow chain %d: read %d bytes, want %d, err=%v",
					record.head, len(got), len(record.data), err)
			}
		}
	}
	verify(p)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenPager(PagerConfig{DBPath: path, MaxCachePages: 4, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	verify(reader)
}

func BenchmarkArtifactCheckpointRetainedPages(b *testing.B) {
	const cachePages, pageCount = 16, 256
	path := filepath.Join(b.TempDir(), "checkpoint.pages")
	var retainedBytes uint64
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		p, first := stagePrivateArtifactPages(b, path, cachePages, pageCount)
		b.StartTimer()
		if err := p.Checkpoint(); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		retainedBytes += uint64(p.CacheStats().CachedPages) * uint64(p.PageSize())
		p.UnpinPage(first)
		if err := p.Close(); err != nil {
			b.Fatal(err)
		}
		if err := os.Remove(path); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(retainedBytes)/float64(b.N), "cache-B/op")
}

func TestArtifactOrderedLeafWorkingSet(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered.pages")
	p, err := OpenPager(PagerConfig{DBPath: path, MaxCachePages: 1024, ArtifactBuild: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	tx, err := p.BeginTx()
	if err != nil {
		t.Fatal(err)
	}
	tree := newOrderedTreeBuilder(p, tx)
	defer tree.releaseLeaf()
	run := p.writeRunBytes() / p.pageSize
	// Include both inline leaves and overflow chains. The record header
	// pushes quarter-page values above the default inline threshold.
	payloads := [2][]byte{bytes.Repeat([]byte{9}, p.pageSize/8), bytes.Repeat([]byte{7}, p.pageSize/4)}
	count := run * 32
	for i := range count {
		if err := tree.append(RowKey(int64(i)), payloads[i%2]); err != nil {
			t.Fatal(err)
		}
	}
	if err := tree.finish(); err != nil {
		t.Fatal(err)
	}
	if got := p.CacheStats().CachedPages; got > 2*run+8 {
		t.Fatalf("retained %d pages for runs of %d", got, run)
	}
	root := tree.tree.Root()
	if err := p.CommitTx(tx); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenPager(PagerConfig{DBPath: path, ReadOnly: true, MaxCachePages: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	index := NewBTree(reader, root)
	for i := range count {
		found, err := index.GetValue(RowKey(int64(i)), func(got []byte) error {
			if !bytes.Equal(got, payloads[i%2]) {
				t.Fatalf("bad payload at row %d", i)
			}
			return nil
		})
		if err != nil || !found {
			t.Fatalf("row %d: found=%t err=%v", i, found, err)
		}
	}
}
