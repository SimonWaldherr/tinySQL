package pager

import (
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"
)

func TestFreeManagerLoadRejectsInvalidChainsWithoutChangingState(t *testing.T) {
	valid := make([]byte, 64)
	page := InitFreeListPage(valid, 1)
	page.AddEntry(7)
	cycle := bytesCopy(valid)
	WrapFreeListPage(cycle).SetNextFreeList(1)
	badCount := bytesCopy(valid)
	binary.LittleEndian.PutUint32(badCount[freeListCountOff:], ^uint32(0))
	missing := bytesCopy(valid)
	WrapFreeListPage(missing).SetNextFreeList(2)

	for name, data := range map[string][]byte{
		"cycle":            cycle,
		"invalid count":    badCount,
		"short page":       {1, 2},
		"later read error": missing,
	} {
		t.Run(name, func(t *testing.T) {
			fm := NewFreeManager()
			fm.Free(99)
			err := fm.LoadFromDisk(1, func(id PageID) ([]byte, error) {
				if id != 1 {
					return nil, errors.New("read failed")
				}
				return data, nil
			})
			if err == nil {
				t.Fatal("expected error")
			}
			if fm.Count() != 1 || fm.AllFree()[0] != 99 {
				t.Fatalf("state changed after failed load: %v", fm.AllFree())
			}
		})
	}
}

func TestFreeManagerLoadReplacesPreviousState(t *testing.T) {
	data := make([]byte, 64)
	InitFreeListPage(data, 1).AddEntry(7)
	fm := NewFreeManager()
	fm.Free(99)
	if err := fm.LoadFromDisk(1, func(PageID) ([]byte, error) { return data, nil }); err != nil {
		t.Fatal(err)
	}
	if fm.Count() != 1 || fm.Alloc() != 7 {
		t.Fatal("load did not replace the previous free set")
	}
}

func bytesCopy(src []byte) []byte { return append([]byte(nil), src...) }

func TestPagerCheckpointKeepsUnchangedFreeList(t *testing.T) {
	cfg := PagerConfig{DBPath: filepath.Join(t.TempDir(), "checkpoints.db"), MaxCachePages: 32}
	open := func() *Pager {
		t.Helper()
		p, err := OpenPager(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}
	checkpoint := func(p *Pager) {
		t.Helper()
		if err := p.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	assertLayout := func(p *Pager, root, next PageID, size int64) {
		t.Helper()
		sb := p.Superblock()
		info, err := p.FileInfo()
		if err != nil {
			t.Fatal(err)
		}
		if sb.FreeListRoot != root || sb.NextPageID != next || info.Size() != size {
			t.Fatalf("checkpoint changed layout: root %d, next page %d, file size %d", sb.FreeListRoot, sb.NextPageID, info.Size())
		}
	}

	p := open()
	ids := make([]PageID, FreeListCapacity(p.pageSize)+1)
	for i := range ids {
		id, _ := p.AllocPage()
		p.UnpinPage(id)
		ids[i] = id
	}
	for _, id := range ids {
		p.FreePage(id)
	}
	checkpoint(p)
	sb := p.Superblock()
	info, err := p.FileInfo()
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		p.FreePage(ids[0]) // Freeing an already-free page leaves the set unchanged.
		checkpoint(p)
		assertLayout(p, sb.FreeListRoot, sb.NextPageID, info.Size())
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	p = open()
	if p.freeMgr.Count() != len(ids) {
		t.Fatalf("reopened with %d free pages, want %d", p.freeMgr.Count(), len(ids))
	}
	checkpoint(p)
	assertLayout(p, sb.FreeListRoot, sb.NextPageID, info.Size())
	allocated, _ := p.AllocPage()
	p.UnpinPage(allocated)
	if allocated >= sb.FreeListRoot {
		t.Fatalf("expected to reuse a free data page, got %d", allocated)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = open()
	if _, stillFree := p.freeMgr.free[allocated]; stillFree || p.Superblock().FreeListRoot == sb.FreeListRoot {
		t.Fatalf("checkpoint did not persist allocation of page %d", allocated)
	}
}

func BenchmarkCheckpointWithFreePages(b *testing.B) {
	const freeCount = 8192
	path := filepath.Join(b.TempDir(), "checkpoints.db")
	// Use the disposable-build pager to isolate database writes from fsync.
	p, err := OpenPager(PagerConfig{DBPath: path, ArtifactBuild: true, MaxCachePages: 32})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = p.Close() })
	ids := make([]PageID, freeCount)
	for i := range ids {
		id, _ := p.AllocPage()
		ids[i] = id
		p.UnpinPage(id)
	}
	for _, id := range ids {
		p.FreePage(id)
	}
	if err := p.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	before, err := p.FileInfo()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := p.Checkpoint(); err != nil {
			b.Fatal(err)
		}
	}
	after, err := p.FileInfo()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(after.Size()-before.Size())/float64(b.N), "file-B/op")
}
