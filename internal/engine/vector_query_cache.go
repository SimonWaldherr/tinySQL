package engine

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// VectorCacheConfig controls the optional process-wide VEC_SEARCH result
// cache. The existing column/ANN caches remain active independently.
type VectorCacheConfig struct {
	// ResultCacheEntries bounds cached result sets. Zero disables the cache.
	ResultCacheEntries int
	// ResultCacheBytes bounds estimated bytes retained by cached result sets
	// and their keys. Non-positive values select the 16 MiB default.
	ResultCacheBytes int64
	// ResultCacheTTL expires cached result sets. A positive entry limit with a
	// non-positive TTL uses the conservative default of 30 seconds.
	ResultCacheTTL time.Duration
	// Analytics enables the bounded in-memory recent-query window.
	Analytics bool
	// AnalyticsWindow limits how long query events remain visible.
	AnalyticsWindow time.Duration
	// AnalyticsMaxEvents bounds retained query events independently of time.
	AnalyticsMaxEvents int
}

const (
	defaultVectorCacheTTL        = 30 * time.Second
	defaultVectorCacheBytes      = 16 << 20
	defaultVectorAnalyticsWindow = time.Minute
	defaultVectorAnalyticsEvents = 128
)

// DefaultVectorCacheConfig returns the conservative profile: caching and
// analytics are opt-in, while bounded values are ready for enabled features.
func DefaultVectorCacheConfig() VectorCacheConfig {
	return VectorCacheConfig{
		ResultCacheBytes:   defaultVectorCacheBytes,
		ResultCacheTTL:     defaultVectorCacheTTL,
		AnalyticsWindow:    defaultVectorAnalyticsWindow,
		AnalyticsMaxEvents: defaultVectorAnalyticsEvents,
	}
}

// VectorCacheStats is a snapshot suitable for embedding applications and the
// server analytics endpoint. Query names exclude vector contents.
type VectorCacheStats struct {
	Enabled       bool               `json:"enabled"`
	Entries       int                `json:"entries"`
	Hits          uint64             `json:"hits"`
	Misses        uint64             `json:"misses"`
	Evictions     uint64             `json:"evictions"`
	Oversize      uint64             `json:"oversize_rejections"`
	ApproxBytes   int64              `json:"approx_bytes"`
	MaxBytes      int64              `json:"max_bytes"`
	HeapAlloc     uint64             `json:"heap_alloc_bytes"`
	RecentQueries []VectorQueryEvent `json:"recent_queries,omitempty"`
}

type VectorQueryEvent struct {
	At       time.Time `json:"at"`
	Table    string    `json:"table"`
	Column   string    `json:"column"`
	Metric   string    `json:"metric"`
	Index    string    `json:"index"`
	K        int       `json:"k"`
	CacheHit bool      `json:"cache_hit"`
	// Duration covers the vector-search stage, including a cache lookup.
	Duration time.Duration `json:"duration"`
}

type vecQueryCacheKey struct {
	tenant, table, column, metric, index string
	// Names and versions are local to a database. The source identity also
	// distinguishes independent databases, transaction shadows and replacements.
	source     *storage.Table
	version, k int
	query      [32]byte
}
type vecQueryCacheEntry struct {
	rows    []vecScoredRow
	expires time.Time
	bytes   int64
}

// Estimate the map's per-entry overhead in addition to the key and value.
const vecQueryCacheEntryBytes = int64(unsafe.Sizeof(vecQueryCacheKey{})+unsafe.Sizeof(vecQueryCacheEntry{})) + 32
const vecQueryCacheRowBytes = int64(unsafe.Sizeof(vecScoredRow{}))

var vecQueryCacheState = struct {
	sync.Mutex
	cfg       VectorCacheConfig
	entries   map[vecQueryCacheKey]vecQueryCacheEntry
	hits      uint64
	misses    uint64
	evictions uint64
	oversize  uint64
	bytes     int64
	events    []VectorQueryEvent
	// lastPrune debounces pruneVecQueryCacheLocked's O(entries+events) sweep —
	// see its doc comment.
	lastPrune time.Time
	// cacheEnabled and analyticsEnabled mirror cfg.ResultCacheEntries>0 &&
	// cfg.ResultCacheTTL>0, and cfg.Analytics, respectively. They exist purely
	// as a lock-free fast path for the VEC_SEARCH hot path (every single
	// search call, regardless of table size or index mode, used to pay two
	// full Lock/Unlock round trips on this one global mutex just to learn
	// "disabled" — see vecQueryCacheEnabled and recordVecQuery below).
	// ConfigureVectorCache is the ONLY writer, and it stores both atomics
	// while still holding the mutex, in the same critical section as the cfg
	// write they mirror — so concurrent ConfigureVectorCache calls can never
	// leave the atomics reflecting an older cfg than the one currently
	// stored. Readers never treat these as a second source of truth for a
	// mutation: getVecQueryCache/putVecQueryCache/recordVecQuery's slow path
	// all re-check the authoritative, lock-protected cfg before touching
	// entries/events.
	cacheEnabled     atomic.Bool
	analyticsEnabled atomic.Bool
}{cfg: DefaultVectorCacheConfig(), entries: make(map[vecQueryCacheKey]vecQueryCacheEntry)}

func ConfigureVectorCache(cfg VectorCacheConfig) {
	vecQueryCacheState.Lock()
	defer vecQueryCacheState.Unlock()
	if cfg.ResultCacheEntries < 0 {
		cfg.ResultCacheEntries = 0
	}
	if cfg.ResultCacheBytes <= 0 {
		cfg.ResultCacheBytes = defaultVectorCacheBytes
	}
	if cfg.AnalyticsMaxEvents < 0 {
		cfg.AnalyticsMaxEvents = 0
	}
	if cfg.ResultCacheEntries > 0 && cfg.ResultCacheTTL <= 0 {
		cfg.ResultCacheTTL = defaultVectorCacheTTL
	}
	if cfg.AnalyticsWindow <= 0 {
		cfg.AnalyticsWindow = defaultVectorAnalyticsWindow
	}
	if cfg.Analytics && cfg.AnalyticsMaxEvents == 0 {
		cfg.AnalyticsMaxEvents = defaultVectorAnalyticsEvents
	}
	vecQueryCacheState.cfg = cfg
	vecQueryCacheState.hits = 0
	vecQueryCacheState.misses = 0
	vecQueryCacheState.evictions = 0
	vecQueryCacheState.oversize = 0
	if cfg.ResultCacheEntries == 0 || cfg.ResultCacheTTL <= 0 {
		vecQueryCacheState.entries = make(map[vecQueryCacheKey]vecQueryCacheEntry)
		vecQueryCacheState.bytes = 0
	} else if len(vecQueryCacheState.entries) > cfg.ResultCacheEntries || vecQueryCacheState.bytes > cfg.ResultCacheBytes {
		pruneVecQueryCacheForce(time.Now())
		trimVecQueryCacheLocked(cfg.ResultCacheEntries, cfg.ResultCacheBytes)
	}
	if !cfg.Analytics {
		vecQueryCacheState.events = nil
	}
	// Publish the fast-path flags last, still inside this critical section,
	// so they always end up consistent with the cfg this same call just set.
	vecQueryCacheState.cacheEnabled.Store(cfg.ResultCacheEntries > 0 && cfg.ResultCacheTTL > 0)
	vecQueryCacheState.analyticsEnabled.Store(cfg.Analytics)
}

func VectorCacheAnalytics() VectorCacheStats {
	vecQueryCacheState.Lock()
	defer vecQueryCacheState.Unlock()
	now := time.Now()
	pruneVecQueryCacheForce(now)
	stats := VectorCacheStats{
		Enabled:     vecQueryCacheState.cacheEnabled.Load(),
		Entries:     len(vecQueryCacheState.entries),
		Hits:        vecQueryCacheState.hits,
		Misses:      vecQueryCacheState.misses,
		Evictions:   vecQueryCacheState.evictions,
		Oversize:    vecQueryCacheState.oversize,
		ApproxBytes: vecQueryCacheState.bytes,
		MaxBytes:    vecQueryCacheState.cfg.ResultCacheBytes,
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	stats.HeapAlloc = mem.HeapAlloc
	if vecQueryCacheState.cfg.Analytics {
		stats.RecentQueries = append([]VectorQueryEvent(nil), vecQueryCacheState.events...)
	}
	return stats
}

// vecQueryCacheEnabled reports whether the opt-in result cache is active. When
// it is off (the default), the search path skips hashing the query vector.
// Lock-free atomic read — called on every VEC_SEARCH invocation, so it must
// not contend with concurrent searches on other goroutines; see the
// cacheEnabled field comment on vecQueryCacheState for why this is safe
// without the mutex.
func vecQueryCacheEnabled() bool {
	return vecQueryCacheState.cacheEnabled.Load()
}

// vecAnalyticsEnabled is vecQueryCacheEnabled's counterpart for the
// analytics feature: a lock-free atomic read a caller can check before doing
// any work whose only purpose is building a VectorQueryEvent, so a disabled
// (the default) analytics feature costs nothing on the VEC_SEARCH hot path —
// not even a discarded time.Now() call.
func vecAnalyticsEnabled() bool {
	return vecQueryCacheState.analyticsEnabled.Load()
}

func vecQueryKey(tenant string, table *storage.Table, colName string, a vecSearchArgs) vecQueryCacheKey {
	h := sha256.New()
	// Keep the byte stream identical, but feed complete batches rather than
	// calling the hash writer separately for every vector component.
	var bits [32 * 8]byte
	for remaining := a.queryVec; len(remaining) != 0; {
		n := min(len(remaining), len(bits)/8)
		for i, v := range remaining[:n] {
			binary.LittleEndian.PutUint64(bits[i*8:], mathFloat64bits(v))
		}
		_, _ = h.Write(bits[:n*8])
		remaining = remaining[n:]
	}
	var query [32]byte
	h.Sum(query[:0])
	return vecQueryCacheKey{tenant: tenant, table: table.Name, source: table, column: colName, version: table.Version, metric: a.metric, index: a.indexMode, k: a.k, query: query}
}

func mathFloat64bits(v float64) uint64 { return math.Float64bits(v) }

func getVecQueryCache(key vecQueryCacheKey) ([]vecScoredRow, bool) {
	vecQueryCacheState.Lock()
	if vecQueryCacheState.cfg.ResultCacheEntries <= 0 || vecQueryCacheState.cfg.ResultCacheTTL <= 0 {
		vecQueryCacheState.Unlock()
		return nil, false
	}
	entry, ok := vecQueryCacheState.entries[key]
	if !ok || !time.Now().Before(entry.expires) {
		if ok {
			deleteVecQueryCacheLocked(key, entry)
		}
		vecQueryCacheState.misses++
		vecQueryCacheState.Unlock()
		return nil, false
	}
	vecQueryCacheState.hits++
	// Cache entries are immutable. Let other searches proceed while we copy.
	vecQueryCacheState.Unlock()
	return append([]vecScoredRow(nil), entry.rows...), true
}

func putVecQueryCache(key vecQueryCacheKey, rows []vecScoredRow) {
	vecQueryCacheState.Lock()
	defer vecQueryCacheState.Unlock()
	cfg := vecQueryCacheState.cfg
	if cfg.ResultCacheEntries <= 0 || cfg.ResultCacheTTL <= 0 {
		return
	}
	now := time.Now()
	pruneVecQueryCacheLocked(now)
	keyBytes := vecQueryCacheEntryBytes + int64(len(key.tenant)) + int64(len(key.table)) +
		int64(len(key.column)) + int64(len(key.metric)) + int64(len(key.index))
	if keyBytes > cfg.ResultCacheBytes || int64(len(rows)) > (cfg.ResultCacheBytes-keyBytes)/vecQueryCacheRowBytes {
		vecQueryCacheState.oversize++
		return
	}
	bytes := keyBytes + int64(len(rows))*vecQueryCacheRowBytes
	if previous, ok := vecQueryCacheState.entries[key]; ok {
		deleteVecQueryCacheLocked(key, previous)
	}
	trimVecQueryCacheLocked(cfg.ResultCacheEntries-1, cfg.ResultCacheBytes-bytes)
	cachedRows := make([]vecScoredRow, len(rows))
	copy(cachedRows, rows)
	vecQueryCacheState.entries[key] = vecQueryCacheEntry{rows: cachedRows, expires: now.Add(cfg.ResultCacheTTL), bytes: bytes}
	vecQueryCacheState.bytes += bytes
}

func deleteVecQueryCacheLocked(key vecQueryCacheKey, entry vecQueryCacheEntry) {
	delete(vecQueryCacheState.entries, key)
	vecQueryCacheState.bytes -= entry.bytes
}

func trimVecQueryCacheLocked(maxEntries int, maxBytes int64) {
	if len(vecQueryCacheState.entries) <= maxEntries && vecQueryCacheState.bytes <= maxBytes {
		return
	}
	for key, entry := range vecQueryCacheState.entries {
		deleteVecQueryCacheLocked(key, entry)
		vecQueryCacheState.evictions++
		if len(vecQueryCacheState.entries) <= maxEntries && vecQueryCacheState.bytes <= maxBytes {
			break
		}
	}
}

// purgeVecQueryCacheFor removes query-result cache entries made obsolete by a
// rolled-back DML statement. Normally table versions invalidate these entries;
// rollback restores the old version, so the explicit purge is required.
func purgeVecQueryCacheFor(tenant, table string) {
	vecQueryCacheState.Lock()
	for key, entry := range vecQueryCacheState.entries {
		if key.tenant == tenant && key.table == table {
			deleteVecQueryCacheLocked(key, entry)
		}
	}
	vecQueryCacheState.Unlock()
}

func recordVecQuery(event VectorQueryEvent) {
	// Fast path: analytics is off by default, so the overwhelmingly common
	// call (every VEC_SEARCH invocation makes one) skips the mutex entirely.
	// See the analyticsEnabled field comment on vecQueryCacheState.
	if !vecQueryCacheState.analyticsEnabled.Load() {
		return
	}
	vecQueryCacheState.Lock()
	defer vecQueryCacheState.Unlock()
	// Re-check under the lock: cfg is the sole source of truth. A concurrent
	// ConfigureVectorCache call may have disabled analytics between the
	// atomic load above and acquiring the lock here; without this recheck an
	// in-flight call could resurrect vecQueryCacheState.events right after
	// ConfigureVectorCache had just cleared it to nil.
	if !vecQueryCacheState.cfg.Analytics {
		return
	}
	pruneVecQueryCacheLocked(event.At)
	max := vecQueryCacheState.cfg.AnalyticsMaxEvents
	if max <= 0 {
		max = 128
	}
	if len(vecQueryCacheState.events) == max {
		// Reuse the full window instead of allocating a copy on every query.
		copy(vecQueryCacheState.events, vecQueryCacheState.events[1:])
		vecQueryCacheState.events[max-1] = event
		return
	}
	vecQueryCacheState.events = append(vecQueryCacheState.events, event)
	if len(vecQueryCacheState.events) > max {
		vecQueryCacheState.events = append([]VectorQueryEvent(nil), vecQueryCacheState.events[len(vecQueryCacheState.events)-max:]...)
	}
}

// vecQueryCachePruneInterval debounces pruneVecQueryCacheLocked's sweep.
// putVecQueryCache and recordVecQuery both call it, and vector_search.go
// calls both in sequence for essentially every cache-miss VEC_SEARCH
// invocation (a put immediately followed by a record) — without debouncing,
// every miss paid for the same O(entries+events) scan twice back-to-back,
// microseconds apart, with nothing new to prune the second time. Bounding it
// to run at most this often turns that into "at most once per interval"
// regardless of query volume. getVecQueryCache's own per-key TTL check (its
// sole correctness contract: never return an expired entry) does not go
// through this function at all, so debouncing the bulk sweep cannot let a
// stale entry be served — it only delays when already-expired entries are
// bulk-collected from the map and old analytics events are trimmed.
const vecQueryCachePruneInterval = 250 * time.Millisecond

func pruneVecQueryCacheLocked(now time.Time) {
	if !now.After(vecQueryCacheState.lastPrune.Add(vecQueryCachePruneInterval)) {
		return
	}
	vecQueryCacheState.lastPrune = now
	pruneVecQueryCacheForce(now)
}

// pruneVecQueryCacheForce runs the sweep unconditionally, bypassing the
// debounce in pruneVecQueryCacheLocked. Used by VectorCacheAnalytics, an
// explicit "what's the state right now" query rather than a hot per-search
// path, where a caller reasonably expects the returned Entries/RecentQueries
// to reflect the current TTL/window rather than a snapshot up to
// vecQueryCachePruneInterval stale.
func pruneVecQueryCacheForce(now time.Time) {
	for k, v := range vecQueryCacheState.entries {
		if !now.Before(v.expires) {
			deleteVecQueryCacheLocked(k, v)
		}
	}
	if vecQueryCacheState.cfg.Analytics {
		cutoff := now.Add(-vecQueryCacheState.cfg.AnalyticsWindow)
		n := 0
		for _, e := range vecQueryCacheState.events {
			if !e.At.Before(cutoff) {
				vecQueryCacheState.events[n] = e
				n++
			}
		}
		clear(vecQueryCacheState.events[n:])
		vecQueryCacheState.events = vecQueryCacheState.events[:n]
	}
}
