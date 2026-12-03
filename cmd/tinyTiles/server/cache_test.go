package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"

	tinytiles "github.com/Karte-Bayern/tinyTiles"
	"github.com/Karte-Bayern/tinyTiles/offline"
	tiles "github.com/SimonWaldherr/tinySQL/tiles"
)

type cacheTileSource struct{ data []byte }

func (s cacheTileSource) Info(context.Context) (tiles.SourceInfo, error) {
	return tiles.SourceInfo{Name: "cache.fixture", TileCount: 1, TileBytes: int64(len(s.data)), MaxTileBytes: int64(len(s.data)), Metadata: map[string]string{"format": "pbf"}}, nil
}
func (s cacheTileSource) ScanTiles(_ context.Context, visit func(tiles.Tile) error) error {
	return visit(tiles.Tile{Key: tiles.Key{Z: 2, X: 1, Y: 2}, Data: s.data})
}
func cacheDataset(tb testing.TB) (*tinytiles.Dataset, []byte) {
	tb.Helper()
	data := bytes.Repeat([]byte("tile-payload"), 3000)
	artifact := filepath.Join(tb.TempDir(), "cache.ttiles")
	if _, err := tiles.ImportTiles(tb.Context(), cacheTileSource{data}, artifact, &tiles.ImportOptions{BatchSize: 1, MaxMemoryBytes: 8 << 20}); err != nil {
		tb.Fatal(err)
	}
	ds, err := tinytiles.Open(tb.Context(), artifact, tinytiles.OpenOptions{Readers: 2, MaxMemoryBytes: 1 << 20})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = ds.Close() })
	return ds, data
}

func TestTileCacheBoundsAndLRU(t *testing.T) {
	c := newTileCache(8)
	payload := tilePayload{data: []byte("abc"), checksum: "x"}
	a, b, d := tiles.Key{Z: 2, X: 0}, tiles.Key{Z: 2, X: 1}, tiles.Key{Z: 2, X: 2}
	c.put(a, payload)
	c.put(b, payload)
	c.get(a)
	c.put(d, payload)
	if _, ok := c.get(b); ok {
		t.Fatal("least recently used tile was not evicted")
	}
	if _, ok := c.get(a); !ok {
		t.Fatal("recent tile was evicted")
	}
	c.put(b, tilePayload{data: make([]byte, 9)})
	if c.used != 8 || len(c.entries) != 2 {
		t.Fatalf("budget exceeded: bytes=%d entries=%d", c.used, len(c.entries))
	}
	many := newTileCache(1 << 20)
	for i := 0; i < tileCacheMaxEntries+10; i++ {
		many.put(tiles.Key{Z: 20, X: i}, tilePayload{})
	}
	if len(many.entries) != tileCacheMaxEntries {
		t.Fatal("entry bound not enforced")
	}
	var disabled *tileCache
	disabled.put(a, payload)
	if _, ok := disabled.get(a); ok {
		t.Fatal("disabled cache returned a tile")
	}
}

func TestTileCacheAdmissionEvictsMultipleEntries(t *testing.T) {
	cache := newTileCache(12)
	a, b, c, d := tiles.Key{Z: 2, X: 0}, tiles.Key{Z: 2, X: 1}, tiles.Key{Z: 2, X: 2}, tiles.Key{Z: 2, X: 3}
	cache.put(a, tilePayload{data: []byte("aaaa")})
	cache.put(b, tilePayload{data: []byte("bbb"), checksum: "b"})
	cache.put(c, tilePayload{data: []byte("cccc")})
	held, ok := cache.get(b)
	if !ok {
		t.Fatal("missing cached tile")
	}
	cache.get(c)
	cache.put(d, tilePayload{data: []byte("dddddddd")})
	for _, key := range []tiles.Key{a, b} {
		if _, ok := cache.get(key); ok {
			t.Errorf("evicted tile %v was still cached", key)
		}
	}
	if got, ok := cache.get(c); !ok || string(got.data) != "cccc" {
		t.Fatal("the most recently used tile was evicted")
	}
	if got, ok := cache.get(d); !ok || string(got.data) != "dddddddd" || cache.used != 12 || len(cache.entries) != 2 {
		t.Fatalf("admission left an inconsistent cache: hit=%t used=%d entries=%d", ok, cache.used, len(cache.entries))
	}
	if string(held.data) != "bbb" || held.checksum != "b" {
		t.Fatal("eviction changed a payload already returned to a caller")
	}
}

func TestTileCachePresenceUpgradeRespectsBudget(t *testing.T) {
	cache := newTileCache(4)
	a, b, c := tiles.Key{Z: 2, X: 0}, tiles.Key{Z: 2, X: 1}, tiles.Key{Z: 2, X: 2}
	cache.put(a, tilePayload{data: []byte("aaa")})
	cache.put(b, tilePayload{presenceOnly: true})
	cache.put(c, tilePayload{data: []byte("c")})
	cache.put(b, tilePayload{data: []byte("bbbb")})
	cache.put(b, tilePayload{presenceOnly: true})
	payload, found := cache.get(b)
	if !found || payload.presenceOnly || string(payload.data) != "bbbb" || cache.used != 4 || len(cache.entries) != 1 {
		t.Fatalf("upgrade left an inconsistent cache: hit=%t used=%d entries=%d payload=%#v", found, cache.used, len(cache.entries), payload)
	}
}

func BenchmarkTileCacheEviction(b *testing.B) {
	for _, tc := range []struct {
		name    string
		budget  int64
		limit   int
		payload tilePayload
	}{
		{"byte_limit", 64 << 10, 256, tilePayload{data: make([]byte, 256)}},
		{"entry_limit", 64 << 10, tileCacheMaxEntries, tilePayload{missing: true}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			cache := newTileCache(tc.budget)
			for i := range tc.limit {
				cache.put(tiles.Key{Z: 20, X: i}, tc.payload)
			}
			b.ReportAllocs()
			for i := tc.limit; b.Loop(); i++ {
				cache.put(tiles.Key{Z: 20, X: i % 65536}, tc.payload)
			}
		})
	}
}

func TestCachedTilesHTTPAndConcurrentRequests(t *testing.T) {
	ds, data := cacheDataset(t)
	s, err := New(Config{Dataset: ds, DatasetID: "cache", TileCacheBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	paths := []string{"/tiles/2/1/1.mvt", "/sync/tiles/" + s.revision + "/2/1/2"}
	for _, path := range paths {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 || !bytes.Equal(w.Body.Bytes(), data) || w.Header().Get(offline.HeaderTileChecksum) != offline.Checksum(data) {
			t.Fatalf("bad tile response: %d", w.Code)
		}
		head := httptest.NewRecorder()
		h.ServeHTTP(head, httptest.NewRequest("HEAD", path, nil))
		if head.Code != 200 || head.Body.Len() != 0 || head.Header().Get("Content-Length") != w.Header().Get("Content-Length") {
			t.Fatal("HEAD mismatch")
		}
		etag := w.Header().Get("ETag")
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			for _, values := range [][]string{{etag}, {"W/" + etag}, {`"unrelated,tag", W/` + etag}, {`"unrelated"`, etag}, {"*"}} {
				req := httptest.NewRequest(method, path, nil)
				for _, value := range values {
					req.Header.Add("If-None-Match", value)
				}
				conditional := httptest.NewRecorder()
				h.ServeHTTP(conditional, req)
				if conditional.Code != http.StatusNotModified || conditional.Body.Len() != 0 || conditional.Header().Get("ETag") != etag {
					t.Fatalf("%s %s with validators %q: status=%d body=%d bytes ETag=%q", method, path, values, conditional.Code, conditional.Body.Len(), conditional.Header().Get("ETag"))
				}
			}
		}
	}
	if len(s.tileCache.entries) != 1 {
		t.Fatal("XYZ and TMS did not share a cached tile")
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest("GET", paths[j%2], nil))
				if !bytes.Equal(w.Body.Bytes(), data) {
					t.Error("concurrent payload mismatch")
				}
			}
		}()
	}
	wg.Wait()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := s.lookupTile(ctx, tiles.Key{Z: 2, X: 1, Y: 2}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled hit: %v", err)
	}
	if _, err := s.hasTile(ctx, tiles.Key{Z: 2, X: 1, Y: 2}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled presence check: %v", err)
	}
	if _, found, err := s.lookupTile(t.Context(), tiles.Key{Z: 2, X: 0, Y: 0}); err != nil || found {
		t.Fatal("missing tile became a hit")
	}
	other, err := New(Config{Dataset: ds, DatasetID: "cache", TileCacheBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if len(other.tileCache.entries) != 0 {
		t.Fatal("new server inherited an old cache")
	}
	if _, err := New(Config{Dataset: ds, DatasetID: "cache", TileCacheBytes: -1}); err == nil {
		t.Fatal("negative budget accepted")
	}
}

func TestConditionalTileCacheUpgradesFromPresence(t *testing.T) {
	ds, data := cacheDataset(t)
	s, err := New(Config{Dataset: ds, DatasetID: "cache", TileCacheBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	key := tiles.Key{Z: 2, X: 1, Y: 2}
	conditional := httptest.NewRequest(http.MethodHead, "/tiles/2/1/1.mvt", nil)
	conditional.Header.Set("If-None-Match", "*")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, conditional)
	if w.Code != http.StatusNotModified || w.Body.Len() != 0 || w.Header().Get(offline.HeaderTileChecksum) != "" {
		t.Fatalf("conditional HEAD: status=%d bytes=%d headers=%v", w.Code, w.Body.Len(), w.Header())
	}
	if payload, ok := s.tileCache.get(key); !ok || !payload.presenceOnly || payload.missing || s.tileCache.used != 0 {
		t.Fatal("conditional request cached more than tile presence")
	}

	request := httptest.NewRequest(http.MethodGet, "/sync/tiles/"+s.revision+"/2/1/2", nil)
	request.Header.Set("If-None-Match", `"stale"`)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, request)
	checksum := offline.Checksum(data)
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), data) || w.Header().Get(offline.HeaderTileChecksum) != checksum {
		t.Fatalf("GET after presence hit: status=%d bytes=%d headers=%v", w.Code, w.Body.Len(), w.Header())
	}
	if payload, ok := s.tileCache.get(key); !ok || payload.presenceOnly || !bytes.Equal(payload.data, data) || payload.checksum != checksum || len(s.tileCache.entries) != 1 {
		t.Fatal("payload lookup did not upgrade the shared cache entry")
	}
}

func TestMissingTileConditionalResponses(t *testing.T) {
	ds, _ := cacheDataset(t)
	s, err := New(Config{Dataset: ds, DatasetID: "cache", TileCacheBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	for _, tc := range []struct {
		path, tag string
		status    int
	}{
		{"/tiles/2/0/3.mvt", ":xyz:2/0/3", http.StatusNoContent},
		{"/sync/tiles/" + s.revision + "/2/0/0", ":tms:2/0/0", http.StatusNotFound},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			for _, validator := range []string{"*", quoteETag(s.revision + tc.tag)} {
				req := httptest.NewRequest(method, tc.path, nil)
				req.Header.Set("If-None-Match", validator)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				if w.Code != tc.status || w.Header().Get("ETag") != "" {
					t.Fatalf("%s %s with validator %q: status=%d ETag=%q", method, tc.path, validator, w.Code, w.Header().Get("ETag"))
				}
			}
		}
	}
	key := tiles.Key{Z: 2, X: 0, Y: 0}
	if entry, ok := s.tileCache.get(key); !ok || !entry.missing || len(s.tileCache.entries) != 1 {
		t.Fatal("XYZ and TMS did not share the cached absence")
	}
}

func TestIfNoneMatchEntityTags(t *testing.T) {
	const etag = `"id,part"`
	for _, tc := range []struct {
		fields []string
		match  bool
	}{
		{[]string{`"other", , W/"id,part", `}, true},
		{[]string{`"other"`, "\tW/" + etag + "\t"}, true},
		{[]string{`"id", "part"`}, false},
		{[]string{`w/"id,part"`}, false},
		{[]string{etag + ` "other"`}, false},
		{[]string{etag + `, "invalid space"`}, false},
		{[]string{etag + `, "unterminated`}, false},
		{[]string{etag, "*"}, false},
		{[]string{`"*"`}, false},
	} {
		if got := matchesIfNoneMatch(tc.fields, etag); got != tc.match {
			t.Errorf("If-None-Match %q = %t, want %t", tc.fields, got, tc.match)
		}
	}
}

type benchmarkTileWriter struct {
	header        http.Header
	bytes, status int
}

func (w *benchmarkTileWriter) Header() http.Header    { return w.header }
func (w *benchmarkTileWriter) WriteHeader(status int) { w.status = status }
func (w *benchmarkTileWriter) Write(data []byte) (int, error) {
	w.bytes += len(data)
	return len(data), nil
}
func BenchmarkTileServerCache(b *testing.B) {
	ds, data := cacheDataset(b)
	for _, budget := range []int64{0, 1, 1 << 20} {
		b.Run(fmt.Sprintf("bytes=%d", budget), func(b *testing.B) {
			s, err := New(Config{Dataset: ds, DatasetID: "cache", TileCacheBytes: budget})
			if err != nil {
				b.Fatal(err)
			}
			h := s.Handler()
			req := httptest.NewRequest("GET", "/tiles/2/1/1.mvt", nil)
			w := &benchmarkTileWriter{header: make(http.Header)}
			h.ServeHTTP(w, req)
			b.ReportAllocs()
			for b.Loop() {
				clear(w.header)
				w.bytes = 0
				w.status = 200
				h.ServeHTTP(w, req)
				if w.status != 200 || w.bytes != len(data) {
					b.Fatal("bad response")
				}
			}
		})
	}
}

func BenchmarkTileServerConditional(b *testing.B) {
	ds, _ := cacheDataset(b)
	for _, budget := range []int64{0, 1 << 20} {
		s, err := New(Config{Dataset: ds, DatasetID: "cache", TileCacheBytes: budget})
		if err != nil {
			b.Fatal(err)
		}
		h := s.Handler()
		for _, tc := range []struct{ name, path, tag string }{
			{"XYZ", "/tiles/2/1/1.mvt", ":xyz:2/1/1"},
			{"TMS", "/sync/tiles/" + s.revision + "/2/1/2", ":tms:2/1/2"},
		} {
			b.Run(fmt.Sprintf("%s/bytes=%d", tc.name, budget), func(b *testing.B) {
				req := httptest.NewRequest(http.MethodGet, tc.path, nil)
				etag := quoteETag(s.revision + tc.tag)
				req.Header.Set("If-None-Match", etag)
				w := &benchmarkTileWriter{header: make(http.Header)}
				h.ServeHTTP(w, req)
				b.ReportAllocs()
				for b.Loop() {
					clear(w.header)
					w.status = 0
					h.ServeHTTP(w, req)
					if w.status != http.StatusNotModified || w.bytes != 0 || w.header.Get("ETag") != etag {
						b.Fatal("bad conditional response")
					}
				}
			})
		}
	}
}

func BenchmarkTileServerMissingTile(b *testing.B) {
	ds, _ := cacheDataset(b)
	for _, budget := range []int64{0, 1 << 20} {
		b.Run(fmt.Sprintf("bytes=%d", budget), func(b *testing.B) {
			s, err := New(Config{Dataset: ds, DatasetID: "cache", TileCacheBytes: budget})
			if err != nil {
				b.Fatal(err)
			}
			h := s.Handler()
			req := httptest.NewRequest(http.MethodGet, "/tiles/2/0/3.mvt", nil)
			w := &benchmarkTileWriter{header: make(http.Header)}
			h.ServeHTTP(w, req)
			b.ReportAllocs()
			for b.Loop() {
				clear(w.header)
				w.status = 0
				h.ServeHTTP(w, req)
				if w.status != http.StatusNoContent || w.bytes != 0 {
					b.Fatal("bad missing tile response")
				}
			}
		})
	}
}

func TestXYZRevisionCachePolicy(t *testing.T) {
	ds, _ := cacheDataset(t)
	s, err := New(Config{Dataset: ds, DatasetID: "cache", TileCacheBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	for _, tc := range []struct {
		query  string
		status int
		policy string
	}{
		{"", 200, "public, max-age=0, must-revalidate"},
		{"?tinytiles_rev=" + s.revision, 200, "public, max-age=31536000, immutable"},
		{"?tinytiles_rev=old-revision", 404, ""},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/tiles/2/1/1.mvt"+tc.query, nil))
		if w.Code != tc.status || w.Header().Get("Cache-Control") != tc.policy {
			t.Fatalf("query=%q status=%d policy=%q", tc.query, w.Code, w.Header().Get("Cache-Control"))
		}
	}
}
