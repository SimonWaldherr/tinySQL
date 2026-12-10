// Package storage - Memory management and buffer pool implementation
//
// What: Configurable memory limits with LRU eviction for hybrid storage
// How: Track memory usage, evict least recently used tables when limit exceeded
// Why: Enable databases larger than available RAM while maintaining performance

package storage

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// CacheStrategy defines the eviction policy for the buffer pool.
type CacheStrategy int

const (
	StrategyNone CacheStrategy = iota // No eviction (full in-memory)
	StrategyLRU                       // Least Recently Used
	StrategyLFU                       // Least Frequently Used (future)
	StrategyARC                       // Adaptive Replacement Cache (future)
)

func (s CacheStrategy) String() string {
	switch s {
	case StrategyNone:
		return "None"
	case StrategyLRU:
		return "LRU"
	case StrategyLFU:
		return "LFU"
	case StrategyARC:
		return "ARC"
	default:
		return "Unknown"
	}
}

// MemoryPolicy defines memory management configuration.
type MemoryPolicy struct {
	// Maximum memory usage in bytes (0 = unlimited)
	MaxMemoryBytes int64

	// Cache eviction strategy
	Strategy CacheStrategy

	// Start evicting when memory usage exceeds this ratio (0.0-1.0)
	EvictionThreshold float64

	// Tables that should always stay in memory
	PinnedTables []string

	// Tables that should never be cached
	IgnoreTables []string

	// Enable eviction (if false, OOM when limit reached)
	EnableEviction bool

	// Number of tables to evict in one batch
	EvictionBatchSize int

	// Track access patterns for better eviction decisions
	TrackAccessPatterns bool

	// Time window for access tracking
	AccessWindow time.Duration
}

// DefaultMemoryPolicy returns a sensible default configuration.
func DefaultMemoryPolicy() *MemoryPolicy {
	return &MemoryPolicy{
		MaxMemoryBytes:      0, // Unlimited (current behavior)
		Strategy:            StrategyNone,
		EvictionThreshold:   0.8,
		EnableEviction:      false,
		EvictionBatchSize:   10,
		TrackAccessPatterns: true,
		AccessWindow:        5 * time.Minute,
	}
}

// LimitedMemoryPolicy returns a policy with memory limits.
func LimitedMemoryPolicy(maxMB int64) *MemoryPolicy {
	return &MemoryPolicy{
		MaxMemoryBytes:      maxMB * 1024 * 1024,
		Strategy:            StrategyLRU,
		EvictionThreshold:   0.8,
		EnableEviction:      true,
		EvictionBatchSize:   5,
		TrackAccessPatterns: true,
		AccessWindow:        5 * time.Minute,
	}
}

// BufferPool manages in-memory tables with configurable eviction.
type BufferPool struct {
	policy *MemoryPolicy

	// Current memory usage (atomic for lock-free reads)
	currentMemory atomic.Int64

	// Hit/miss/eviction counters, atomic for the same reason currentMemory
	// is: Get() — the hottest call on this type, invoked on every table
	// reference under Hybrid/PagedIndex storage modes — used to take
	// stats.mu once per call just to increment one of these two counters.
	// Kept outside CacheStats itself (unlike stats.HitRate/EvictionSize/
	// TablesInMemory, which change far less often and stay mutex-protected)
	// so GetStats's public CacheStats snapshot type keeps its plain int64
	// fields; see recordHit/recordMiss/GetStats.
	cacheHits     atomic.Int64
	cacheMisses   atomic.Int64
	evictionCount atomic.Int64

	// admissionRejects counts Put calls refused because the table does not
	// fit the budget even after eviction, and largestRejectedBytes is the
	// biggest size ever refused. Together they separate the two reasons a
	// hit rate can be low: a merely cold working set (rejects stay 0, a
	// larger budget helps) versus a table that no eviction can make room
	// for (rejects climb on every access, and only a budget above
	// largestRejectedBytes will ever cache it). Without them both look
	// identical from the outside — see HybridBackend.LoadTable, whose
	// caller learns nothing from a refused Put.
	admissionRejects     atomic.Int64
	largestRejectedBytes atomic.Int64

	// pinnedSet/ignoreSet are policy.PinnedTables/IgnoreTables (an admin-set
	// config list, fixed for this pool's lifetime) indexed into a map once at
	// construction, so isPinned/isIgnored — checked on every single Put — are
	// O(1) instead of an O(len(PinnedTables)+len(IgnoreTables)) linear scan.
	pinnedSet map[string]bool
	ignoreSet map[string]bool

	// Table cache: tenant -> table name -> cached table
	cache map[string]map[string]*CachedTable

	// LRU eviction queue
	lru *LRUQueue

	// Access statistics
	stats *CacheStats

	mu sync.RWMutex

	// evictionSaver, if set, is invoked synchronously by evictLRU for each
	// candidate table right before it is dropped from the cache, so a
	// backend can flush an unsaved mutation before the pool's pointer to it
	// — possibly the only remaining reference — disappears. It must not
	// call back into this BufferPool's own Put/Get/Remove/Snapshot: evictLRU
	// always runs with bp.mu already held, and sync.RWMutex is not
	// reentrant. It returns false to veto the eviction of that table for now
	// (the backend could not save it without waiting for something slow, such
	// as a snapshot write of the same table that is in flight): the table
	// stays cached, and the pool, which holds bp.mu for the whole call, never
	// stalls its readers behind that wait.
	evictionSaver func(tenant, name string, table *Table) bool
}

// CachedTable wraps a table with caching metadata.
type CachedTable struct {
	Table       *Table
	Size        int64
	LoadedAt    time.Time
	LastAccess  time.Time
	AccessCount int64
	Pinned      bool

	// Disk location (for lazy loading - future)
	OnDisk     bool
	DiskOffset int64

	mu sync.RWMutex
}

// LRUQueue implements least-recently-used eviction.
type LRUQueue struct {
	head, tail *LRUNode
	nodes      map[string]*LRUNode
	size       int
	mu         sync.Mutex
}

// LRUNode is a node in the LRU doubly-linked list.
type LRUNode struct {
	key        string // "tenant:table"
	table      *CachedTable
	prev, next *LRUNode
}

// CacheStats tracks buffer pool performance metrics.
type CacheStats struct {
	MemoryUsed        int64
	MemoryLimit       int64
	MemoryUtilization float64

	CacheHits   int64
	CacheMisses int64
	HitRate     float64

	EvictionCount int64
	EvictionSize  int64

	// AdmissionRejects counts table caching attempts refused because the
	// table exceeds the budget even after eviction; LargestRejectedBytes is
	// the largest size refused. A nonzero AdmissionRejects means some table
	// is being re-read from disk on every single access, which a larger
	// budget fixes only once it clears LargestRejectedBytes.
	AdmissionRejects     int64
	LargestRejectedBytes int64

	TablesInMemory int
	TablesOnDisk   int

	mu sync.RWMutex
}

// NewBufferPool creates a buffer pool with the given policy.
func NewBufferPool(policy *MemoryPolicy) *BufferPool {
	if policy == nil {
		policy = DefaultMemoryPolicy()
	}

	bp := &BufferPool{
		policy:    policy,
		cache:     make(map[string]map[string]*CachedTable),
		lru:       NewLRUQueue(),
		stats:     &CacheStats{MemoryLimit: policy.MaxMemoryBytes},
		pinnedSet: toSet(policy.PinnedTables),
		ignoreSet: toSet(policy.IgnoreTables),
	}

	bp.currentMemory.Store(0)
	return bp
}

// toSet builds a lookup set from a name list; nil for an empty list so
// isPinned/isIgnored's map read on a pool with no configured names stays a
// single nil-map lookup (always false) rather than allocating an empty map.
func toSet(names []string) map[string]bool {
	if len(names) == 0 {
		return nil
	}
	set := make(map[string]bool, len(names))
	for _, name := range names {
		set[name] = true
	}
	return set
}

// NewLRUQueue creates an empty LRU queue.
func NewLRUQueue() *LRUQueue {
	return &LRUQueue{
		nodes: make(map[string]*LRUNode),
	}
}

// Put adds or updates a table in the buffer pool.
func (bp *BufferPool) Put(tenant, name string, table *Table) error {
	return bp.putWithSize(tenant, name, table, EstimateTableSize(table))
}

// putWithSize is Put with the size supplied by the caller, for a caller that
// must not read the table's rows to estimate it (a snapshot save mirrors the
// live table, which writers may be changing, and estimates from its snapshot).
func (bp *BufferPool) putWithSize(tenant, name string, table *Table, tableSize int64) error {
	return bp.putSized(tenant, name, table, tableSize, false)
}

// mirrorWithSize is putWithSize for a snapshot save that mirrors the live table it
// copied: when the pool holds a DIFFERENT table object under the name by now (the
// live one was evicted and reloaded from the file just written, or replaced), that
// object is newer and is left alone; replacing it would drop its unsaved changes.
// A snapshot save holds no content lock, so it also cannot evict tables whose
// eviction callback might need to save their live rows.
func (bp *BufferPool) mirrorWithSize(tenant, name string, table *Table, tableSize int64) error {
	return bp.putSized(tenant, name, table, tableSize, true)
}

func (bp *BufferPool) putSized(tenant, name string, table *Table, tableSize int64, snapshotMirror bool) error {
	key := tenant + ":" + name

	// Check if table is pinned or should be ignored
	pinned := bp.isPinned(name)
	ignored := bp.isIgnored(name)

	if ignored {
		return nil // Don't cache
	}

	bp.mu.Lock()
	defer bp.mu.Unlock()

	resident := bp.cache[tenant][name]
	growth := tableSize
	if resident != nil {
		if snapshotMirror && resident.Table != table {
			return nil
		}
		growth -= resident.Size
	}

	// Replacing a resident entry only needs space for its growth. In
	// particular, syncing a table that takes up most of the budget must
	// not evict or save the table again merely to update its accounting.
	if limit := bp.policy.MaxMemoryBytes; limit > 0 && !pinned && growth > 0 {
		// Even an empty pool cannot fit this table. Keep the resident
		// working set instead of making its next accesses reload from disk.
		if tableSize > limit {
			bp.recordAdmissionReject(tableSize)
			return fmt.Errorf("memory limit exceeded: table requires %d bytes, pool limit is %d", tableSize, limit)
		}
		currentMem := bp.currentMemory.Load()
		threshold := int64(float64(limit) * bp.policy.EvictionThreshold)
		if !snapshotMirror && currentMem+growth > threshold {
			if !bp.policy.EnableEviction {
				bp.recordAdmissionReject(tableSize)
				return fmt.Errorf("memory limit exceeded: %d/%d bytes", currentMem, limit)
			}
			bp.evictLRU(growth, resident)
			currentMem = bp.currentMemory.Load()
		}
		if currentMem+growth > limit {
			bp.recordAdmissionReject(tableSize)
			return fmt.Errorf("memory limit exceeded: table requires %d bytes with %d/%d resident", tableSize, currentMem, limit)
		}
	}

	// Get or create tenant cache
	if bp.cache[tenant] == nil {
		bp.cache[tenant] = make(map[string]*CachedTable)
	}

	// Check if table already cached
	if cached, exists := bp.cache[tenant][name]; exists {
		// Update existing. Guarded by cached.mu (the same lock Get takes)
		// so this write path can't race with Get's reads/writes of these
		// same CachedTable fields after Get has released bp.mu.
		cached.mu.Lock()
		oldSize := cached.Size
		cached.Table = table
		cached.Size = tableSize
		cached.LastAccess = time.Now()
		cached.AccessCount++
		cached.mu.Unlock()

		// Update memory usage
		bp.currentMemory.Add(tableSize - oldSize)

		// Update LRU
		bp.lru.Access(key, cached)
	} else {
		// Add new
		cached := &CachedTable{
			Table:       table,
			Size:        tableSize,
			LoadedAt:    time.Now(),
			LastAccess:  time.Now(),
			AccessCount: 1,
			Pinned:      pinned,
		}

		bp.cache[tenant][name] = cached
		bp.currentMemory.Add(tableSize)

		// Add to LRU
		bp.lru.Add(key, cached)

		// Update stats
		bp.stats.mu.Lock()
		bp.stats.TablesInMemory++
		bp.stats.mu.Unlock()
	}

	// Update stats
	bp.updateStats()

	return nil
}

// SetEvictionSaver installs the callback evictLRU invokes on each table it
// is about to drop from the cache. See the evictionSaver field for the
// no-reentrancy constraint.
func (bp *BufferPool) SetEvictionSaver(f func(tenant, name string, table *Table) bool) {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.evictionSaver = f
}

// PooledEntry is one resident cache entry returned by Snapshot.
type PooledEntry struct {
	Tenant string
	Name   string
	Table  *Table
}

// Snapshot returns every table currently resident in the pool. The returned
// Table pointers are shared with the cache (and with whatever caller is
// still holding the lease DB.Get returned) — callers must not assume
// exclusive access to them.
func (bp *BufferPool) Snapshot() []PooledEntry {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	out := make([]PooledEntry, 0)
	for tenant, tc := range bp.cache {
		for name, cached := range tc {
			cached.mu.RLock()
			t := cached.Table
			cached.mu.RUnlock()
			out = append(out, PooledEntry{Tenant: tenant, Name: name, Table: t})
		}
	}
	return out
}

// peek reports the resident table without recording an access.
func (bp *BufferPool) peek(tenant, name string) *Table {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	if cached := bp.cache[tenant][name]; cached != nil {
		return cached.Table
	}
	return nil
}

// Get retrieves a table from the buffer pool and records the access.
func (bp *BufferPool) Get(tenant, name string) (*Table, bool) {
	key := tenant + ":" + name

	bp.mu.RLock()
	tenantCache, tenantExists := bp.cache[tenant]
	if !tenantExists {
		bp.mu.RUnlock()
		bp.recordMiss()
		return nil, false
	}

	cached, tableExists := tenantCache[name]
	bp.mu.RUnlock()

	if !tableExists {
		bp.recordMiss()
		return nil, false
	}

	// Update access time
	cached.mu.Lock()
	cached.LastAccess = time.Now()
	cached.AccessCount++
	table := cached.Table
	cached.mu.Unlock()

	// Update LRU
	bp.lru.Access(key, cached)

	// Record hit
	bp.recordHit()

	return table, true
}

// Remove removes a table from the buffer pool.
func (bp *BufferPool) Remove(tenant, name string) {
	bp.remove(tenant, name, nil)
}

// removeIfSame removes the entry only while it still holds table: a caller
// undoing its own Put must not evict a newer table another caller cached under
// the same name since.
func (bp *BufferPool) removeIfSame(tenant, name string, table *Table) {
	bp.remove(tenant, name, table)
}

// remove deletes the entry, or, with only set, deletes it only if it caches that
// very table.
func (bp *BufferPool) remove(tenant, name string, only *Table) {
	key := tenant + ":" + name

	bp.mu.Lock()
	defer bp.mu.Unlock()

	if tenantCache, exists := bp.cache[tenant]; exists {
		if cached, exists := tenantCache[name]; exists && (only == nil || cached.Table == only) {
			bp.currentMemory.Add(-cached.Size)
			delete(tenantCache, name)

			bp.lru.Remove(key)

			bp.stats.mu.Lock()
			bp.stats.TablesInMemory--
			bp.stats.mu.Unlock()
		}
		if len(tenantCache) == 0 {
			delete(bp.cache, tenant)
		}
	}

	bp.updateStats()
}

// evictLRU evicts least recently used tables, except keep, to free up space. Bounded by
// two independent limits — freed >= needed (enough memory reclaimed) or
// evicted == EvictionBatchSize (don't stall a single Put call evicting
// unboundedly) — whichever comes first.
func (bp *BufferPool) evictLRU(needed int64, keep *CachedTable) {
	freed := int64(0)
	evicted := 0
	type vetoedEntry struct {
		key    string
		cached *CachedTable
	}
	var vetoed []vetoedEntry
	defer func() {
		for _, v := range vetoed {
			bp.lru.Add(v.key, v.cached)
		}
	}()

	for freed < needed && evicted < bp.policy.EvictionBatchSize {
		key, cached := bp.lru.RemoveLRU()
		if key == "" {
			break // No more tables to evict
		}

		// RemoveLRU already popped this node out of LRU tracking entirely
		// (it's not re-inserted below). For a pinned table that's the
		// desired end state — pinned tables are permanently exempt from
		// eviction, so dropping them from LRU bookkeeping for good is
		// correct, not a leak: they simply stop being eviction candidates
		// from this point on while remaining in bp.cache untouched. This
		// does mean a run of many pinned tables reaching the LRU tail can
		// burn through EvictionBatchSize without freeing any memory, but
		// the loop still terminates (lru.size strictly decreases each
		// iteration via RemoveLRU, so key == "" is reached eventually).
		if cached.Pinned {
			continue
		}
		if cached == keep {
			vetoed = append(vetoed, vetoedEntry{key: key, cached: cached})
			continue
		}

		// Parse key
		tenant, name := bp.parseKey(key)
		if tenantCache, exists := bp.cache[tenant]; exists {
			// Give the backend a chance to persist this table before its
			// pool-held pointer — possibly the only remaining reference to
			// an in-place mutation — is dropped for good.
			if bp.evictionSaver != nil && !bp.evictionSaver(tenant, name, cached.Table) {
				// Vetoed: keep it cached, and back in the LRU once the loop
				// is done (re-adding it now would let the loop pop it again).
				vetoed = append(vetoed, vetoedEntry{key: key, cached: cached})
				continue
			}
			delete(tenantCache, name)
			if len(tenantCache) == 0 {
				delete(bp.cache, tenant)
			}
			freed += cached.Size
			evicted++

			bp.evictionCount.Add(1)
			bp.stats.mu.Lock()
			bp.stats.EvictionSize += cached.Size
			bp.stats.TablesInMemory--
			bp.stats.mu.Unlock()
		}
	}

	bp.currentMemory.Add(-freed)
}

// isPinned checks if a table should always stay in memory.
func (bp *BufferPool) isPinned(name string) bool {
	return bp.pinnedSet[name]
}

// isIgnored checks if a table should not be cached.
func (bp *BufferPool) isIgnored(name string) bool {
	return bp.ignoreSet[name]
}

// parseKey splits "tenant:table" into components.
func (bp *BufferPool) parseKey(key string) (tenant, name string) {
	for i, ch := range key {
		if ch == ':' {
			return key[:i], key[i+1:]
		}
	}
	return "", key
}

// recordHit increments the cache hit counter. Lock-free: see the
// BufferPool.cacheHits field comment.
func (bp *BufferPool) recordHit() {
	bp.cacheHits.Add(1)
}

// recordMiss increments the cache miss counter. Lock-free: see the
// BufferPool.cacheHits field comment.
func (bp *BufferPool) recordMiss() {
	bp.cacheMisses.Add(1)
}

// recordAdmissionReject notes one Put refused for want of budget space and
// keeps the running maximum of refused sizes. Both counters are advisory
// telemetry, so the max is raced up with a plain compare-and-swap loop
// rather than serialized behind bp.mu: losing a concurrent update can only
// mean the reported maximum lags one rejection behind, never that it
// reports a size that was not actually refused.
func (bp *BufferPool) recordAdmissionReject(size int64) {
	bp.admissionRejects.Add(1)
	for {
		prev := bp.largestRejectedBytes.Load()
		if size <= prev || bp.largestRejectedBytes.CompareAndSwap(prev, size) {
			return
		}
	}
}

// updateStats updates computed statistics.
func (bp *BufferPool) updateStats() {
	memUsed := bp.currentMemory.Load()

	bp.stats.mu.Lock()
	bp.stats.MemoryUsed = memUsed

	if bp.policy.MaxMemoryBytes > 0 {
		bp.stats.MemoryUtilization = float64(memUsed) / float64(bp.policy.MaxMemoryBytes)
	}
	bp.stats.mu.Unlock()
}

// GetStats returns a copy of current statistics. HitRate is computed fresh
// from the live hit/miss counters rather than a stored field: those counters
// change on every Get (see recordHit/recordMiss), far more often than
// updateStats runs (Put/Remove only), so a stored HitRate would read stale
// after any Get-only stretch.
func (bp *BufferPool) GetStats() CacheStats {
	hits := bp.cacheHits.Load()
	misses := bp.cacheMisses.Load()
	var hitRate float64
	if total := hits + misses; total > 0 {
		hitRate = float64(hits) / float64(total)
	}

	bp.stats.mu.RLock()
	defer bp.stats.mu.RUnlock()

	// Return copy without mutex
	return CacheStats{
		MemoryUsed:        bp.stats.MemoryUsed,
		MemoryLimit:       bp.stats.MemoryLimit,
		MemoryUtilization: bp.stats.MemoryUtilization,
		CacheHits:         hits,
		CacheMisses:       misses,
		HitRate:           hitRate,
		EvictionCount:     bp.evictionCount.Load(),
		EvictionSize:      bp.stats.EvictionSize,

		AdmissionRejects:     bp.admissionRejects.Load(),
		LargestRejectedBytes: bp.largestRejectedBytes.Load(),

		TablesInMemory: bp.stats.TablesInMemory,
		TablesOnDisk:   bp.stats.TablesOnDisk,
	}
}

// GetMemoryUsage returns current memory usage in bytes.
func (bp *BufferPool) GetMemoryUsage() int64 {
	return bp.currentMemory.Load()
}

// GetMemoryLimit returns the configured memory limit.
func (bp *BufferPool) GetMemoryLimit() int64 {
	return bp.policy.MaxMemoryBytes
}

// Add adds a node to the LRU queue (most recent).
func (lru *LRUQueue) Add(key string, table *CachedTable) {
	lru.mu.Lock()
	defer lru.mu.Unlock()

	// Remove if already exists
	if node, exists := lru.nodes[key]; exists {
		lru.remove(node)
	}

	// Create new node
	node := &LRUNode{
		key:   key,
		table: table,
	}

	// Add to front
	lru.addFront(node)
	lru.nodes[key] = node
	lru.size++
}

// Access moves a node to the front (most recent).
func (lru *LRUQueue) Access(key string, table *CachedTable) {
	lru.mu.Lock()
	defer lru.mu.Unlock()

	if node, exists := lru.nodes[key]; exists {
		// Repeated hits on the most recent table need no list mutation.
		// LastAccess is already maintained on CachedTable; the queue needs
		// only relative order, not a second wall-clock sample per hit.
		if node == lru.head {
			return
		}
		lru.remove(node)
		lru.addFront(node)
	}
}

// Remove removes a node from the queue.
func (lru *LRUQueue) Remove(key string) {
	lru.mu.Lock()
	defer lru.mu.Unlock()

	if node, exists := lru.nodes[key]; exists {
		lru.remove(node)
		delete(lru.nodes, key)
		lru.size--
	}
}

// RemoveLRU removes and returns the least recently used node.
func (lru *LRUQueue) RemoveLRU() (string, *CachedTable) {
	lru.mu.Lock()
	defer lru.mu.Unlock()

	if lru.tail == nil {
		return "", nil
	}

	node := lru.tail
	lru.remove(node)
	delete(lru.nodes, node.key)
	lru.size--

	return node.key, node.table
}

// addFront adds a node to the front of the queue.
func (lru *LRUQueue) addFront(node *LRUNode) {
	node.next = lru.head
	node.prev = nil

	if lru.head != nil {
		lru.head.prev = node
	}
	lru.head = node

	if lru.tail == nil {
		lru.tail = node
	}
}

// remove removes a node from the queue.
func (lru *LRUQueue) remove(node *LRUNode) {
	if node.prev != nil {
		node.prev.next = node.next
	} else {
		lru.head = node.next
	}

	if node.next != nil {
		node.next.prev = node.prev
	} else {
		lru.tail = node.prev
	}
}

// EstimateTableSize estimates memory usage of a table in bytes.
func EstimateTableSize(t *Table) int64 {
	if t == nil {
		return 0
	}

	// Header: table name, column metadata
	headerSize := int64(len(t.Name) + 100)

	// Column metadata
	for _, col := range t.Cols {
		headerSize += int64(len(col.Name) + 50)
	}

	// Row data
	rowSize := int64(0)
	if len(t.Rows) > 0 {
		// Sample first row
		for _, val := range t.Rows[0] {
			rowSize += EstimateValueSize(val)
		}
	} else {
		// Estimate from column types
		for _, col := range t.Cols {
			rowSize += EstimateColumnSize(col.Type)
		}
	}

	totalSize := headerSize + (rowSize * int64(len(t.Rows)))

	// Add overhead (pointers, maps, slices)
	overhead := totalSize / 10 // ~10% overhead

	return totalSize + overhead
}

// EstimateValueSize estimates the memory size of a value.
func EstimateValueSize(val any) int64 {
	if val == nil {
		return 8 // Pointer size
	}

	switch v := val.(type) {
	case int, int64, uint64, float64:
		return 8
	case int32, uint32, float32:
		return 4
	case int16, uint16:
		return 2
	case int8, uint8, bool:
		return 1
	case string:
		return int64(len(v) + 16) // String header + data
	case []byte:
		return int64(len(v) + 24) // Slice header + data
	default:
		return 64 // Default estimate
	}
}

// EstimateColumnSize estimates the average size of a column type.
func EstimateColumnSize(typ ColType) int64 {
	switch typ {
	case Int64Type, IntType, UintType, Uint64Type, Float64Type, FloatType:
		return 8
	case Int32Type, Uint32Type, Float32Type:
		return 4
	case Int16Type, Uint16Type:
		return 2
	case Int8Type, Uint8Type, BoolType, ByteType:
		return 1
	case StringType, TextType:
		return 32 // Average string
	case JsonType, JsonbType:
		return 128 // Average JSON
	case TimeType, DateType, DateTimeType, TimestampType:
		return 24
	case DecimalType, MoneyType:
		return 32 // big.Rat storage estimate
	case UUIDType:
		return 16
	case BlobType:
		return 128
	case XMLType:
		return 128
	case IntervalType:
		return 16
	case GeometryType:
		return 128
	default:
		return 16 // Default
	}
}
