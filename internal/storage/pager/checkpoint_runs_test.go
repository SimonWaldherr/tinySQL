package pager

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func stageCheckpointRun(tb testing.TB, cfg PagerConfig, count int) (*Pager, PageID) {
	tb.Helper()
	cfg.DBPath = filepath.Join(tb.TempDir(), "checkpoint.db")
	p, err := OpenPager(cfg)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = p.Close() })
	tx, err := p.BeginTx()
	if err != nil {
		tb.Fatal(err)
	}
	var first PageID
	for i := range count {
		id, buf := p.AllocPage()
		if i == 0 {
			first = id
		}
		if err := InitOverflowPage(buf, id).SetData([]byte{byte(i), byte(i >> 8), 0}); err != nil {
			tb.Fatal(err)
		}
		if err := p.writeTreePage(tx, id, buf); err != nil {
			tb.Fatal(err)
		}
		p.UnpinPage(id)
	}
	if err := p.CommitTx(tx); err != nil {
		tb.Fatal(err)
	}
	return p, first
}

func TestCheckpointPageRuns(t *testing.T) {
	const count = 67
	for _, tc := range []struct {
		name string
		cfg  PagerConfig
	}{
		{"wal", PagerConfig{MaxCachePages: 4}},
		{"small_cache", PagerConfig{IOProfile: IOProfileHDD, PageSize: MinPageSize, MaxCacheBytes: 8 * MinPageSize}},
		{"single_frame", PagerConfig{IOProfile: IOProfileSSD, MaxCachePages: 1}},
		{"artifact", PagerConfig{IOProfile: IOProfileNVMe, PageSize: MaxPageSize, MaxCachePages: 16, ArtifactBuild: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, first := stageCheckpointRun(t, tc.cfg, count)
			if _, err := p.ReadPage(first); err != nil {
				t.Fatal(err)
			}
			if err := p.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			stats := p.CacheStats()
			if stats.CachedPages != stats.MaxPages || stats.PinnedPages != 1 || !p.pageCached(first) {
				t.Fatalf("expected the pinned page within the cache limit, got %+v", stats)
			}
			p.UnpinPage(first)
			run := p.writeRunBytes() / p.PageSize()
			writes := func(n int) int64 { return int64((n + run - 1) / run) }
			if stats.CheckpointWrites != writes(count) || cap(p.checkpointBuf) > p.writeRunBytes() {
				t.Fatalf("run of %d pages: %d writes, %d scratch bytes", run, stats.CheckpointWrites, cap(p.checkpointBuf))
			}
			// A second checkpoint must neither write nor change the clean
			// pages separating the three dirty runs.
			tx, err := p.BeginTx()
			if err != nil {
				t.Fatal(err)
			}
			var changed [count]byte
			for _, pos := range []int{9, 2, 8, 1, 5, 7} {
				id := first + PageID(pos)
				buf, err := p.ReadPage(id)
				if err != nil {
					t.Fatal(err)
				}
				changed[pos] = 1
				WrapOverflowPage(buf).Data()[2] = 1
				if err := p.writeTreePage(tx, id, buf); err != nil {
					t.Fatal(err)
				}
				p.UnpinPage(id)
			}
			if err := p.CommitTx(tx); err != nil {
				t.Fatal(err)
			}
			if err := p.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			if got, want := p.CacheStats().CheckpointWrites-stats.CheckpointWrites, writes(2)+writes(1)+writes(3); got != want {
				t.Fatalf("sparse checkpoint: %d writes, want %d", got, want)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			reader, err := OpenPager(PagerConfig{DBPath: p.Path(), ReadOnly: true, MaxCachePages: 2})
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			for i := range count {
				id := first + PageID(i)
				buf, err := reader.ReadPage(id)
				if err != nil {
					t.Fatalf("page %d: %v", id, err)
				}
				if got := WrapOverflowPage(buf).Data(); !bytes.Equal(got, []byte{byte(i), byte(i >> 8), changed[i]}) {
					t.Fatalf("page %d: got %x", id, got)
				}
				reader.UnpinPage(id)
			}
		})
	}
}

func TestCheckpointFailedRunCanRetry(t *testing.T) {
	const count = 8
	p, _ := stageCheckpointRun(t, PagerConfig{MaxCachePages: 2}, count)
	// Force the data write to fail without disturbing the committed WAL.
	ro, err := os.Open(p.Path())
	if err != nil {
		t.Fatal(err)
	}
	rw := p.file
	p.file = ro
	err = p.Checkpoint()
	p.file = rw
	_ = ro.Close()
	if err == nil || len(p.pool.dirty) != count || p.CacheStats().CheckpointWrites != 1 {
		t.Fatalf("flush error=%v, dirty pages=%d, writes=%d", err, len(p.pool.dirty), p.CacheStats().CheckpointWrites)
	}
	if info, err := os.Stat(p.WALPath()); err != nil || info.Size() <= WALFileHdrSize {
		t.Fatalf("missing recovery records after failure: %v, %v", info, err)
	}
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if len(p.pool.dirty) != 0 || p.CacheStats().CachedPages != 2 {
		t.Fatalf("retry left %d dirty pages, stats %+v", len(p.pool.dirty), p.CacheStats())
	}
	if info, err := os.Stat(p.WALPath()); err != nil || info.Size() != WALFileHdrSize {
		t.Fatalf("unexpected WAL after retry: %v, %v", info, err)
	}
}

// Time the dirty-page writes separately from WAL and database syncs. Each
// iteration reuses the same 2 MiB of committed pages on the local filesystem.
func BenchmarkCheckpointPageRuns(b *testing.B) {
	const count = 256
	for _, profile := range []IOProfile{IOProfileAuto, IOProfileDefault, IOProfileHDD, IOProfileSSD, IOProfileNVMe, IOProfileNetwork} {
		name := string(profile)
		if profile == IOProfileAuto {
			name = "auto"
		}
		b.Run(name, func(b *testing.B) {
			p, _ := stageCheckpointRun(b, PagerConfig{IOProfile: profile}, count)
			if err := p.Checkpoint(); err != nil {
				b.Fatal(err)
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			before := p.checkpointWrites.Load()
			b.ReportAllocs()
			b.SetBytes(count * int64(p.PageSize()))
			for b.Loop() {
				b.StopTimer()
				for _, frame := range p.pool.pages {
					p.pool.markDirty(frame)
				}
				b.StartTimer()
				if err := p.flushDirtyPages(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(p.checkpointWrites.Load()-before)/float64(b.N), "writeat/op")
		})
	}
}
