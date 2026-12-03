package engine

import (
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ftsPreparedQueryCache keeps the corpus-dependent portion of an FTS query
// plan: wildcard expansion, the postings-derived candidate set, and the tree
// with dense term IDs/BM25 weights bound. The parsed syntax tree is already
// cached by parseCachedFTSQuery, but rebuilding these three pieces on every
// request still made repeated RAG questions pay map walks, allocations, and
// logarithms after the document index itself was warm.
//
// Entries are immutable. They are keyed by the same table/column-set identity
// as the document cache and validated against both table pointer and Version,
// so no prepared plan can survive a source-row mutation or a DROP+CREATE that
// happens to reuse a name/version pair.
const (
	ftsPreparedQueryCacheMaxEntries   = 256
	ftsPreparedQueryCacheDefaultBytes = 32 << 20
)

type ftsPreparedQueryCacheKey struct {
	doc   ftsDocCacheKey
	query string
}

type ftsPreparedQueryCacheEntry struct {
	table      *storage.Table
	version    int
	node       *ftsQueryNode
	candidates ftsCandidates
	bytes      uint64
}

var (
	ftsPreparedQueryCacheMu       sync.RWMutex
	ftsPreparedQueryCache         = make(map[ftsPreparedQueryCacheKey]ftsPreparedQueryCacheEntry)
	ftsPreparedQueryCacheBytes    uint64
	ftsPreparedQueryCacheMaxBytes = ftsPreparedQueryCacheLimit()
	// ftsPreparedQueryCacheSnapshot mirrors the map above for lock-free reads,
	// the same way vecSearchColumnCacheSnapshot does for the vector column cache
	// (vector_search.go).
	//
	// Every FTS_SEARCH — and so every hybrid RAG_SEARCH, which runs an FTS pass
	// on each question — reads this cache once, and the warm hit is by far the
	// common case. Taking an RWMutex read lock for it means all concurrent
	// retrievals contend on one shared reader counter's cache line, which is
	// exactly the cost that shows up on a many-core server and not on a
	// single-threaded benchmark.
	//
	// Freshness is unaffected: it was never the mutex that made a cached plan
	// valid, but the table-pointer and Version comparison against the entry
	// itself, which the lock-free path performs identically. Entries are
	// immutable once published (see the type's doc comment).
	ftsPreparedQueryCacheSnapshot atomic.Pointer[map[ftsPreparedQueryCacheKey]ftsPreparedQueryCacheEntry]
)

func ftsPreparedQueryCacheLimit() uint64 {
	if bytes, err := strconv.ParseUint(os.Getenv("TINYSQL_RAG_CACHE_FTS_PREPARED_BYTES"), 10, 64); err == nil {
		return bytes
	}
	return ftsPreparedQueryCacheDefaultBytes
}

func init() {
	empty := make(map[ftsPreparedQueryCacheKey]ftsPreparedQueryCacheEntry)
	ftsPreparedQueryCacheSnapshot.Store(&empty)
}

// publishFTSPreparedQueryCacheSnapshotLocked refreshes the lock-free snapshot
// from the authoritative map. Callers must hold ftsPreparedQueryCacheMu and
// must call this after every mutation — insert and delete alike, since a purge
// that skipped it would leave lock-free readers serving plans for a dropped
// table. Bounded by ftsPreparedQueryCacheMaxEntries, so the copy is cheap next
// to the wildcard expansion and IDF binding that produced the new entry.
func publishFTSPreparedQueryCacheSnapshotLocked() {
	snap := make(map[ftsPreparedQueryCacheKey]ftsPreparedQueryCacheEntry, len(ftsPreparedQueryCache))
	for k, v := range ftsPreparedQueryCache {
		snap[k] = v
	}
	ftsPreparedQueryCacheSnapshot.Store(&snap)
}

// prepareFTSQuery returns a corpus-bound, immutable query tree and the rows
// it may match. cache must be the current document cache for table/cols.
func prepareFTSQuery(tenant string, table *storage.Table, cols []int, query string, cache ftsDocCacheEntry) (*ftsQueryNode, ftsCandidates) {
	return prepareFTSQueryKeyed(tenant, table, ftsColsCacheKey(cols), query, cache)
}

// prepareFTSQueryKeyed is prepareFTSQuery with colsKey already computed by
// the caller — see getFTSDocCacheKeyed's doc comment for why callers on the
// hot retrieval path thread one computed key through both caches instead of
// recomputing it here from cols.
func prepareFTSQueryKeyed(tenant string, table *storage.Table, colsKey string, query string, cache ftsDocCacheEntry) (*ftsQueryNode, ftsCandidates) {
	key := ftsPreparedQueryCacheKey{
		doc:   ftsDocCacheKey{tenant: tenant, table: table.Name, cols: colsKey},
		query: query,
	}
	version := table.Version

	// Lock-free fast path — see publishFTSPreparedQueryCacheSnapshotLocked.
	if snap := ftsPreparedQueryCacheSnapshot.Load(); snap != nil {
		if entry, ok := (*snap)[key]; ok && entry.table == table && entry.version == version {
			return entry.node, entry.candidates
		}
	}

	node := parseCachedFTSQuery(query)
	if node == nil {
		return nil, ftsCandidates{}
	}
	node = ftsExpandQuery(node, cache.postings)
	candidates := ftsQueryCandidates(node, cache.postings, len(cache.docs))
	node = ftsBindIDF(node, ftsIDFLookup(cache), cache.termIDs)

	computed := ftsPreparedQueryCacheEntry{
		table:      table,
		version:    version,
		node:       node,
		candidates: candidates,
	}
	computed.bytes = ftsPreparedQueryBytes(key, computed)

	ftsPreparedQueryCacheMu.Lock()
	// A concurrent reader may have completed the same immutable plan while we
	// were computing ours. Prefer the published copy so all callers share its
	// backing candidate slice, but never use it if the table changed meanwhile.
	currentVersion := table.Version
	prior, exists := ftsPreparedQueryCache[key]
	if exists && prior.table == table && prior.version == currentVersion {
		ftsPreparedQueryCacheMu.Unlock()
		return prior.node, prior.candidates
	}
	fits := computed.bytes <= ftsPreparedQueryCacheMaxBytes
	// A rejected plan can retire an obsolete plan for this table object.
	// A table in another database can share the same name and cache key.
	replacesObsolete := exists && prior.table == table
	if version == currentVersion && (fits || replacesObsolete) {
		if exists {
			deleteFTSPreparedQueryCacheEntryLocked(key, prior)
		}
		if fits {
			limit := ftsPreparedQueryCacheMaxBytes - computed.bytes
			if len(ftsPreparedQueryCache) >= ftsPreparedQueryCacheMaxEntries || ftsPreparedQueryCacheBytes > limit {
				for oldKey, old := range ftsPreparedQueryCache {
					deleteFTSPreparedQueryCacheEntryLocked(oldKey, old)
					if len(ftsPreparedQueryCache) < ftsPreparedQueryCacheMaxEntries && ftsPreparedQueryCacheBytes <= limit {
						break
					}
				}
			}
			ftsPreparedQueryCache[key] = computed
			ftsPreparedQueryCacheBytes += computed.bytes
		}
		publishFTSPreparedQueryCacheSnapshotLocked()
	}
	ftsPreparedQueryCacheMu.Unlock()
	return node, candidates
}

// Estimate the two map copies, the bound query tree and candidate backing
// capacity. Shared strings and borrowed postings are charged conservatively.
func ftsPreparedQueryBytes(key ftsPreparedQueryCacheKey, entry ftsPreparedQueryCacheEntry) uint64 {
	const mapSlots = 2 * uint64(unsafe.Sizeof(key)+unsafe.Sizeof(entry)+16)
	return mapSlots + uint64(len(key.doc.tenant)) + uint64(len(key.doc.table)) +
		uint64(len(key.doc.cols)) + uint64(len(key.query)) +
		uint64(cap(entry.candidates.rows))*uint64(unsafe.Sizeof(int32(0))) + ftsPreparedNodeBytes(entry.node)
}

func ftsPreparedNodeBytes(node *ftsQueryNode) uint64 {
	if node == nil {
		return 0
	}
	bytes := uint64(unsafe.Sizeof(*node)) + uint64(len(node.op)) + uint64(len(node.term)) + uint64(len(node.prefix))
	bytes += uint64(cap(node.pattern)) * uint64(unsafe.Sizeof(ftsWildcardAtom{}))
	bytes += uint64(cap(node.termIDFs)) * uint64(unsafe.Sizeof(float64(0)))
	bytes += uint64(cap(node.termIDNs)) * uint64(unsafe.Sizeof(int32(0)))
	for _, terms := range [...][]string{node.phrase, node.andTerms, node.orTerms, node.orTermsBound} {
		bytes += uint64(cap(terms)) * uint64(unsafe.Sizeof(""))
		for _, term := range terms {
			bytes += uint64(len(term))
		}
	}
	return bytes + ftsPreparedNodeBytes(node.left) + ftsPreparedNodeBytes(node.right) + ftsPreparedNodeBytes(node.operand)
}

func deleteFTSPreparedQueryCacheEntryLocked(key ftsPreparedQueryCacheKey, entry ftsPreparedQueryCacheEntry) {
	delete(ftsPreparedQueryCache, key)
	ftsPreparedQueryCacheBytes -= entry.bytes
}

// purgeFTSPreparedQueryCachesFor releases corpus-bound query plans alongside
// the document cache when a table is dropped. Version checks are sufficient
// for correctness, but eager purging avoids retaining an otherwise unreachable
// table and its postings through a long-lived server process.
func purgeFTSPreparedQueryCachesFor(tenant, table string) {
	if tenant == "" {
		tenant = "default"
	}
	ftsPreparedQueryCacheMu.Lock()
	before := len(ftsPreparedQueryCache)
	for key, entry := range ftsPreparedQueryCache {
		if key.doc.tenant == tenant && key.doc.table == table {
			deleteFTSPreparedQueryCacheEntryLocked(key, entry)
		}
	}
	if len(ftsPreparedQueryCache) != before {
		publishFTSPreparedQueryCacheSnapshotLocked()
	}
	ftsPreparedQueryCacheMu.Unlock()
}
