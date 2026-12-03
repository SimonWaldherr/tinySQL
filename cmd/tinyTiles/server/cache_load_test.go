package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tinytiles "github.com/Karte-Bayern/tinyTiles"
	"github.com/Karte-Bayern/tinyTiles/offline"
	tiles "github.com/SimonWaldherr/tinySQL/tiles"
)

func waitForPendingTileWaiter(t *testing.T, ctx context.Context, cache *tileCache, key tiles.Key) {
	t.Helper()
	for ctx.Err() == nil {
		cache.mu.Lock()
		pending := cache.reading[key]
		cache.mu.Unlock()
		if pending != nil {
			return
		}
		runtime.Gosched()
	}
	t.Fatal("request did not join the pending tile read")
}

func TestTileCacheSharesReadWithIndependentCancellation(t *testing.T) {
	for _, tt := range []struct {
		name, cancel      string
		budget, wantReads int64
	}{
		{"oversized tile", "", 1, 1},
		{"waiting request cancels", "waiter", 8, 1},
		{"reading request cancels", "reader", 8, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cache := newTileCache(tt.budget)
			key := tiles.Key{Z: 2, X: 1, Y: 2}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			readerCtx, cancelReader := context.WithCancel(ctx)
			defer cancelReader()
			waiterCtx, cancelWaiter := context.WithCancel(ctx)
			defer cancelWaiter()
			started, finish := make(chan struct{}), make(chan struct{})
			body := tilePayload{data: []byte("tile"), checksum: "sum"}
			var reads atomic.Int64
			read := func(ctx context.Context, _ tiles.Key) (tilePayload, error) {
				if reads.Add(1) == 1 {
					close(started)
					select {
					case <-finish:
					case <-ctx.Done():
						return tilePayload{}, ctx.Err()
					}
				}
				return body, nil
			}
			type result struct {
				payload tilePayload
				err     error
			}
			start := func(ctx context.Context) <-chan result {
				done := make(chan result, 1)
				go func() {
					payload, err := cache.lookup(ctx, key, read)
					done <- result{payload, err}
				}()
				return done
			}
			reader := start(readerCtx)
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("initial read did not start")
			}
			waiter := start(waiterCtx)
			waitForPendingTileWaiter(t, ctx, cache, key)
			if tt.cancel == "reader" {
				cancelReader()
			} else {
				if tt.cancel == "waiter" {
					cancelWaiter()
				}
				close(finish)
			}
			for _, request := range []struct {
				name string
				done <-chan result
			}{{"reader", reader}, {"waiter", waiter}} {
				got := <-request.done
				if request.name == tt.cancel {
					if !errors.Is(got.err, context.Canceled) {
						t.Fatalf("canceled %s returned %v", request.name, got.err)
					}
				} else if got.err != nil || !bytes.Equal(got.payload.data, body.data) || got.payload.checksum != body.checksum {
					t.Fatalf("%s returned %v, %v", request.name, got.payload, got.err)
				}
			}
			if got := reads.Load(); got != tt.wantReads {
				t.Fatalf("reads=%d, want %d", got, tt.wantReads)
			}
			if _, present := cache.get(key); present != (tt.budget == 8) {
				t.Fatalf("cached tile=%t with budget %d", present, tt.budget)
			}
		})
	}
}

func TestTileCacheReleasesWaitersOnReadPanic(t *testing.T) {
	cache := newTileCache(8)
	key := tiles.Key{Z: 2, X: 1, Y: 2}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	started, fail := make(chan struct{}), make(chan struct{})
	completed := make(chan any, 1)
	go func() {
		defer func() { completed <- recover() }()
		_, _ = cache.lookup(ctx, key, func(ctx context.Context, _ tiles.Key) (tilePayload, error) {
			close(started)
			select {
			case <-fail:
				panic("test read failure")
			case <-ctx.Done():
				return tilePayload{}, ctx.Err()
			}
		})
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("initial read did not start")
	}
	reader := func(context.Context, tiles.Key) (tilePayload, error) {
		return tilePayload{missing: true}, nil
	}
	waiter := make(chan error, 1)
	go func() {
		_, err := cache.lookup(ctx, key, reader)
		waiter <- err
	}()
	waitForPendingTileWaiter(t, ctx, cache, key)
	close(fail)
	if got := <-completed; got != "test read failure" {
		t.Fatalf("initial request recovered %v", got)
	}
	if err := <-waiter; !errors.Is(err, errTileReadAborted) {
		t.Fatalf("waiting request returned %v", err)
	}
	if got, err := cache.lookup(ctx, key, reader); err != nil || !got.missing {
		t.Fatalf("subsequent read returned %v, %v", got, err)
	}
}

func TestTileCacheLimitsPendingKeys(t *testing.T) {
	cache := newTileCache(8)
	for x := range tileCacheMaxEntries {
		cache.reading[tiles.Key{Z: 20, X: x}] = nil
	}
	key := tiles.Key{Z: 20, X: tileCacheMaxEntries}
	_, err := cache.lookup(t.Context(), key, func(_ context.Context, key tiles.Key) (tilePayload, error) {
		if _, tracked := cache.reading[key]; tracked {
			t.Error("new read exceeded the pending-key limit")
		}
		return tilePayload{missing: true}, nil
	})
	if got, ok := cache.get(key); err != nil || !ok || !got.missing || len(cache.reading) != tileCacheMaxEntries {
		t.Fatalf("read at pending-key limit: payload=%v cached=%t pending=%d err=%v", got, ok, len(cache.reading), err)
	}
}

const tileBurstRequests = 16

type tileBurstSource struct{ data []byte }

func (s tileBurstSource) Info(context.Context) (tiles.SourceInfo, error) {
	return tiles.SourceInfo{Name: "burst.fixture", TileCount: tileBurstRequests, TileBytes: int64(len(s.data) * tileBurstRequests), MaxTileBytes: int64(len(s.data))}, nil
}

func (s tileBurstSource) ScanTiles(_ context.Context, visit func(tiles.Tile) error) error {
	for x := range tileBurstRequests {
		if err := visit(tiles.Tile{Key: tiles.Key{Z: 5, X: x, Y: 2}, Data: s.data}); err != nil {
			return err
		}
	}
	return nil
}

func BenchmarkTileServerBurst(b *testing.B) {
	data := bytes.Repeat([]byte{123}, 256<<10)
	artifact := filepath.Join(b.TempDir(), "burst.ttiles")
	if _, err := tiles.ImportTiles(b.Context(), tileBurstSource{data}, artifact, &tiles.ImportOptions{BatchSize: tileBurstRequests, MaxMemoryBytes: 16 << 20}); err != nil {
		b.Fatal(err)
	}
	checksum := offline.Checksum(data)
	for _, distinct := range []bool{false, true} {
		name := "same_tile"
		if distinct {
			name = "distinct_tiles"
		}
		b.Run(name, func(b *testing.B) {
			ds, err := tinytiles.Open(b.Context(), artifact, tinytiles.OpenOptions{Readers: 8, MaxMemoryBytes: 8 << 20})
			if err != nil {
				b.Fatal(err)
			}
			defer ds.Close()
			// The cache is enabled, but the body will miss again in each batch.
			s, err := New(Config{Dataset: ds, DatasetID: "burst", TileCacheBytes: 1})
			if err != nil {
				b.Fatal(err)
			}
			h := s.Handler()
			var jobs [tileBurstRequests]chan (<-chan struct{})
			var workers sync.WaitGroup
			finished := make(chan struct{}, len(jobs))
			for i := range jobs {
				jobs[i] = make(chan (<-chan struct{}))
				x := 0
				if distinct {
					x = i
				}
				path := fmt.Sprintf("/tiles/5/%d/29.mvt", x)
				if i%2 == 0 {
					path = fmt.Sprintf("/sync/tiles/%s/5/%d/2", s.revision, x)
				}
				workerJobs := jobs[i]
				workers.Go(func() {
					request := httptest.NewRequest(http.MethodGet, path, nil)
					w := &benchmarkTileWriter{header: make(http.Header)}
					for start := range workerJobs {
						<-start
						clear(w.header)
						w.bytes = 0
						w.status = http.StatusOK
						h.ServeHTTP(w, request)
						if w.status != http.StatusOK || w.bytes != len(data) || w.header.Get(offline.HeaderTileChecksum) != checksum {
							b.Errorf("tile response: status=%d bytes=%d", w.status, w.bytes)
						}
						finished <- struct{}{}
					}
				})
			}
			defer func() {
				for _, queue := range jobs {
					close(queue)
				}
				workers.Wait()
			}()
			b.ReportAllocs()
			for b.Loop() {
				start := make(chan struct{})
				for _, queue := range jobs {
					queue <- start
				}
				close(start)
				for range jobs {
					<-finished
				}
			}
			b.ReportMetric(float64(len(jobs)), "requests/op")
		})
	}
}
