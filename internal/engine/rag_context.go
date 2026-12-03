package engine

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ─────────────────────── neighbor-chunk index cache ──────────────────────────
//
// The per-document chunk index is a pure function of the source table's contents
// and the two column names, but it used to be rebuilt on every expansion — a
// full scan of the corpus per query, which became the dominant cost of a RAG
// SELECT once retrieval itself was made fast. It is cached here the same way the
// vector column cache and the tokenized-document cache are: keyed by
// (source identity, tenant, table, columns), validated against table.Version.
// Appends extend it lazily. The change log lets it survive updates outside
// the two indexed columns.
//
// Entries are immutable once published, so concurrent queries share one index.

type ragContextIndexCacheKey struct {
	source   *storage.Table
	tenant   string
	table    string
	docCol   string // lower-cased
	chunkCol string // lower-cased
	// filter is nil for ordinary table sources. Pre-filtered RAG_SEARCH
	// expansion uses the immutable, version-scoped row filter as part of the
	// identity so repeated requests can share an authorization-local neighbor
	// index without ever sharing it with another ACL slice.
	filter *ragRowFilter
}

type ragContextIndexCacheEntry struct {
	table         *storage.Table
	version       int
	structVersion int
	rows          int
	index         ragContextIndex
	bytes         uint64
}

// ragContextIndexCacheMaxEntries bounds the cache for the same reason the vector
// and FTS caches are bounded: each entry pins its *storage.Table, so without a
// cap a process that cycles through many tables or column pairs would retain one
// table per orphaned key.
const (
	ragContextIndexCacheMaxEntries   = 256
	ragContextIndexCacheDefaultBytes = 64 << 20
)

var (
	ragContextIndexCacheMu       sync.RWMutex
	ragContextIndexCache         = make(map[ragContextIndexCacheKey]ragContextIndexCacheEntry)
	ragContextIndexCacheBytes    uint64
	ragContextIndexCacheMaxBytes = ragContextCacheLimit()
)

func ragContextCacheLimit() uint64 {
	if limit, err := strconv.ParseUint(os.Getenv("TINYSQL_RAG_CACHE_CONTEXT_BYTES"), 10, 64); err == nil {
		return limit
	}
	return ragContextIndexCacheDefaultBytes
}

// purgeRAGContextCachesFor drops cached neighbor indexes for one table, called
// from DROP TABLE. Purging is always safe: the index rebuilds lazily.
func purgeRAGContextCachesFor(tenant, table string) {
	if tenant == "" {
		tenant = "default"
	}
	ragContextIndexCacheMu.Lock()
	for k, entry := range ragContextIndexCache {
		if k.tenant == tenant && k.table == table {
			deleteRAGContextCacheEntryLocked(k, entry)
		}
	}
	ragContextIndexCacheMu.Unlock()
}

func purgeRAGContextIndexesForFilters(filters map[*ragRowFilter]struct{}) {
	ragContextIndexCacheMu.Lock()
	for key, entry := range ragContextIndexCache {
		if _, evicted := filters[key.filter]; evicted {
			deleteRAGContextCacheEntryLocked(key, entry)
		}
	}
	ragContextIndexCacheMu.Unlock()
}

// getRAGContextIndex returns the neighbor-chunk index for source, building it
// only when no valid cached copy exists. Sources without a stable identity (CTE
// results, in-memory fused hit sets) are always built fresh.
func getRAGContextIndex(source ragSource, docCol, chunkCol string) ragContextIndex {
	if !source.tableSource || source.table == nil {
		return ragBuildContextIndex(source, docCol, chunkCol)
	}
	key := ragContextCacheKey(source, docCol, chunkCol)
	if index, ok := reuseRAGContextIndex(source, key, true); ok {
		return index
	}
	index := ragBuildContextIndex(source, docCol, chunkCol)
	cacheRAGContextIndex(source, key, index)
	return index
}

func cacheRAGContextIndex(source ragSource, key ragContextIndexCacheKey, index ragContextIndex) {
	entry := ragContextIndexCacheEntry{
		table:         source.table,
		version:       source.table.Version,
		structVersion: source.table.StructVersion(),
		rows:          len(source.rawRows),
		index:         index,
	}
	// Account for the map slot, key strings and the referenced filter. Charge
	// the possible lazy int32 view without reading its mutable slice header.
	overhead := uint64(unsafe.Sizeof(key)+unsafe.Sizeof(entry)) + 32 +
		uint64(len(key.tenant)) + uint64(len(key.table)) + uint64(len(key.docCol)) + uint64(len(key.chunkCol))
	if filter := key.filter; filter != nil {
		overhead += uint64(unsafe.Sizeof(*filter)) + uint64(cap(filter.rows))*uint64(unsafe.Sizeof(int(0))) +
			uint64(len(filter.rows))*uint64(unsafe.Sizeof(int32(0)))
	}
	entry.bytes = overhead + min(index.retainedBytes, math.MaxUint64-overhead)
	ragContextIndexCacheMu.Lock()
	putRAGContextCacheEntryLocked(key, entry)
	ragContextIndexCacheMu.Unlock()
}

func putRAGContextCacheEntryLocked(key ragContextIndexCacheKey, entry ragContextIndexCacheEntry) {
	if !key.filter.mayRetainIn(ragContextFilterDependent) {
		return
	}
	if previous, ok := ragContextIndexCache[key]; ok {
		deleteRAGContextCacheEntryLocked(key, previous)
	}
	// The caller can still use an oversized index for this query. An index of
	// this size cannot fit even if every unrelated entry were evicted.
	if entry.bytes > ragContextIndexCacheMaxBytes {
		return
	}
	trimRAGContextCacheLocked(ragContextIndexCacheMaxEntries-1, ragContextIndexCacheMaxBytes-entry.bytes)
	ragContextIndexCache[key] = entry
	ragContextIndexCacheBytes += entry.bytes
}

func deleteRAGContextCacheEntryLocked(key ragContextIndexCacheKey, entry ragContextIndexCacheEntry) {
	delete(ragContextIndexCache, key)
	ragContextIndexCacheBytes -= entry.bytes
}

func trimRAGContextCacheLocked(maxEntries int, maxBytes uint64) {
	if len(ragContextIndexCache) <= maxEntries && ragContextIndexCacheBytes <= maxBytes {
		return
	}
	for key, entry := range ragContextIndexCache {
		deleteRAGContextCacheEntryLocked(key, entry)
		if len(ragContextIndexCache) <= maxEntries && ragContextIndexCacheBytes <= maxBytes {
			break
		}
	}
}

func ragContextCacheKey(source ragSource, docCol, chunkCol string) ragContextIndexCacheKey {
	return ragContextIndexCacheKey{
		source:   source.table,
		tenant:   source.tenant,
		table:    source.table.Name,
		docCol:   strings.ToLower(docCol),
		chunkCol: strings.ToLower(chunkCol),
		filter:   source.rowFilter,
	}
}

func cachedRAGContextIndex(source ragSource, key ragContextIndexCacheKey) (ragContextIndex, bool) {
	return reuseRAGContextIndex(source, key, false)
}

// Only lookups that need an index for multiple hits pay to index an appended
// tail. Either lookup can reuse a warm index after a payload-only UPDATE.
func reuseRAGContextIndex(source ragSource, key ragContextIndexCacheKey, allowAppend bool) (ragContextIndex, bool) {
	ragContextIndexCacheMu.RLock()
	entry, exists := ragContextIndexCache[key]
	ragContextIndexCacheMu.RUnlock()
	rows := len(source.rawRows)
	if !exists || entry.table != source.table || entry.version > source.table.Version || entry.rows > rows {
		return ragContextIndex{}, false
	}
	structVersion := source.table.StructVersion()
	if entry.version == source.table.Version && entry.structVersion == structVersion && entry.rows == rows {
		return entry.index, true
	}
	if source.rowFilter != nil || (!allowAppend && entry.rows != rows) {
		return ragContextIndex{}, false
	}
	if entry.structVersion != structVersion {
		docIdx, docOK := source.columnIdx[key.docCol]
		chunkIdx, chunkOK := source.columnIdx[key.chunkCol]
		if !docOK || !chunkOK {
			return ragContextIndex{}, false
		}
		// The index stores only document IDs, chunk positions and row numbers.
		// The log also rejects removals, reorders and untracked changes.
		updated, ok := source.table.UpdatedRowsSinceCols(entry.structVersion, storage.ColumnMask(docIdx, chunkIdx))
		if !ok || len(updated) != 0 {
			return ragContextIndex{}, false
		}
	}
	index := ragExtendContextIndex(entry.index, source, key.docCol, key.chunkCol, entry.rows)
	cacheRAGContextIndex(source, key, index)
	return index, true
}

// RAG_CONTEXT loads neighboring chunks for a single retrieved chunk.
//
// Usage:
//
//	SELECT * FROM RAG_CONTEXT('chunks', 'doc_id', 'chunk_index', 'doc-1', 7, 2 [, 1])
//
// Arguments:
//
//	source table/CTE, document id column, chunk index column,
//	document id, center chunk index, chunks before, optional chunks after.
type RAGContextTableFunc struct{}

func (f *RAGContextTableFunc) Name() string { return "RAG_CONTEXT" }

func (f *RAGContextTableFunc) ValidateArgs(args []Expr) error {
	if len(args) < 6 || len(args) > 7 {
		return fmt.Errorf("RAG_CONTEXT requires 6-7 arguments: (source, doc_id_col, chunk_index_col, doc_id, chunk_index, before [, after])")
	}
	return nil
}

func (f *RAGContextTableFunc) Execute(ctx context.Context, args []Expr, env ExecEnv, row Row) (*ResultSet, error) {
	if err := f.ValidateArgs(args); err != nil {
		return nil, err
	}

	sourceName, err := ragStringArg(env, args, row, 0, "source")
	if err != nil {
		return nil, err
	}
	docCol, err := ragStringArg(env, args, row, 1, "doc_id_col")
	if err != nil {
		return nil, err
	}
	chunkCol, err := ragStringArg(env, args, row, 2, "chunk_index_col")
	if err != nil {
		return nil, err
	}
	docID, err := evalExpr(env, args[3], row)
	if err != nil {
		return nil, fmt.Errorf("RAG_CONTEXT doc_id: %w", err)
	}
	centerChunk, err := ragIntArg(env, args, row, 4, "chunk_index")
	if err != nil {
		return nil, err
	}
	before, err := ragIntArg(env, args, row, 5, "before")
	if err != nil {
		return nil, err
	}
	after := 0
	if len(args) == 7 {
		after, err = ragIntArg(env, args, row, 6, "after")
		if err != nil {
			return nil, err
		}
	}
	if before < 0 || after < 0 {
		return nil, fmt.Errorf("RAG_CONTEXT: before/after must be non-negative")
	}

	source, err := ragLoadSource(env, sourceName)
	if err != nil {
		return nil, err
	}

	// Reuse a warm neighbor index when available; a cold single-hit lookup
	// retains the direct scan instead of paying to build the whole index.
	matches := ragFindContextRows(source, docCol, chunkCol, docID, centerChunk, before, after)
	cols := append(append([]string{}, source.cols...), "_context_offset", "_context_rank")
	out := make([]Row, 0, len(matches))
	for i, m := range matches {
		r := source.outputRow(m.sourceRow)
		r["_context_offset"] = m.chunkIndex - centerChunk
		r["_context_rank"] = i + 1
		out = append(out, r)
	}
	return &ResultSet{Cols: cols, Rows: out}, nil
}

// RAG_CONTEXT_FROM expands multiple retrieval hits into neighboring chunks.
//
// Usage:
//
//	WITH topk AS (...)
//	SELECT * FROM RAG_CONTEXT_FROM('chunks', 'doc_id', 'chunk_index',
//	                               'topk', 'doc_id', 'chunk_index', 1 [, 1])
type RAGContextFromTableFunc struct{}

func (f *RAGContextFromTableFunc) Name() string { return "RAG_CONTEXT_FROM" }

func (f *RAGContextFromTableFunc) ValidateArgs(args []Expr) error {
	if len(args) < 7 || len(args) > 8 {
		return fmt.Errorf("RAG_CONTEXT_FROM requires 7-8 arguments: (source, doc_id_col, chunk_index_col, hits, hit_doc_id_col, hit_chunk_index_col, before [, after])")
	}
	return nil
}

func (f *RAGContextFromTableFunc) Execute(ctx context.Context, args []Expr, env ExecEnv, row Row) (*ResultSet, error) {
	if err := f.ValidateArgs(args); err != nil {
		return nil, err
	}

	sourceName, err := ragStringArg(env, args, row, 0, "source")
	if err != nil {
		return nil, err
	}
	docCol, err := ragStringArg(env, args, row, 1, "doc_id_col")
	if err != nil {
		return nil, err
	}
	chunkCol, err := ragStringArg(env, args, row, 2, "chunk_index_col")
	if err != nil {
		return nil, err
	}
	hitsName, err := ragStringArg(env, args, row, 3, "hits")
	if err != nil {
		return nil, err
	}
	hitDocCol, err := ragStringArg(env, args, row, 4, "hit_doc_id_col")
	if err != nil {
		return nil, err
	}
	hitChunkCol, err := ragStringArg(env, args, row, 5, "hit_chunk_index_col")
	if err != nil {
		return nil, err
	}
	before, err := ragIntArg(env, args, row, 6, "before")
	if err != nil {
		return nil, err
	}
	after := 0
	if len(args) == 8 {
		after, err = ragIntArg(env, args, row, 7, "after")
		if err != nil {
			return nil, err
		}
	}
	if before < 0 || after < 0 {
		return nil, fmt.Errorf("RAG_CONTEXT_FROM: before/after must be non-negative")
	}

	source, err := ragLoadSource(env, sourceName)
	if err != nil {
		return nil, err
	}
	hits, err := ragLoadSource(env, hitsName)
	if err != nil {
		return nil, err
	}
	// Validate every hit row's doc/chunk columns up front, so a malformed or
	// mistyped hit set still produces the original hard error instead of
	// ragExpandContextFrom's own lenient per-row skip (that leniency exists
	// so ragExpandContextFrom can also serve RAG_SEARCH's in-memory, not
	// necessarily uniform, fused result set — see its doc comment — but
	// RAG_CONTEXT_FROM's own contract with real callers is to fail loudly on
	// a bad column name or a non-numeric chunk index, exactly as it did
	// before the extract-method refactor).
	hitDocument := hits.outputColumn(hitDocCol)
	hitChunk := hits.outputColumn(hitChunkCol)
	for hitIdx := 0; hitIdx < hits.len(); hitIdx++ {
		if _, ok := hitDocument.value(hits, hitIdx); !ok {
			return nil, fmt.Errorf("RAG_CONTEXT_FROM: hit column %q not found", hitDocCol)
		}
		chunkVal, ok := hitChunk.value(hits, hitIdx)
		if !ok {
			return nil, fmt.Errorf("RAG_CONTEXT_FROM: hit column %q not found", hitChunkCol)
		}
		if _, err := toInt(chunkVal); err != nil {
			return nil, fmt.Errorf("RAG_CONTEXT_FROM %s: %w", hitChunkCol, err)
		}
	}

	return ragExpandContextFrom(source, hits, docCol, chunkCol, hitDocCol, hitChunkCol, before, after), nil
}

// ragExpandContextFrom implements the neighbor-expansion core of
// RAG_CONTEXT_FROM: build a per-document chunk index over source, then for
// each row in hits find neighboring chunks (within before/after of the hit's
// chunk position), merging overlapping provenance across hits and ranking by
// (hit rank, hit order, |offset|, chunk identity). Extracted verbatim from
// RAGContextFromTableFunc.Execute so RAG_SEARCH (rag_search.go) can reuse the
// exact same expansion logic against an in-memory fused result set instead of
// a named table/CTE.
func ragExpandContextFrom(source, hits ragSource, docCol, chunkCol, hitDocCol, hitChunkCol string, before, after int) *ResultSet {
	cols := append(append([]string{}, source.cols...), "_hit_rank", "_context_offset", "_context_rank", "_context_hits")
	if hits.len() == 0 {
		return &ResultSet{Cols: cols, Rows: []Row{}}
	}
	contexts := getRAGContextIndex(source, docCol, chunkCol)
	// Each group of equal chunk positions has the same first source row in
	// every window. Use that row to look up its candidate across hits.
	candidates := make(map[int]int)
	// Bound the estimate so a huge requested window cannot force a huge
	// allocation before we know how many neighboring chunks actually exist.
	width := 1 + min(before, 255)
	width += min(after, 256-width)
	capacity := 256
	if hits.len() <= capacity/width {
		capacity = hits.len() * width
	}
	ordered := make([]ragContextCandidate, 0, min(capacity, source.len()))
	addHit := func(docID any, centerChunk, hitRank, hitIdx int) {
		document := ragContextDocumentKey(docID)
		matches := contexts.findDocument(document, centerChunk, before, after)
		for start := 0; start < len(matches); {
			m := matches[start]
			end := start + 1
			for end < len(matches) && matches[end].chunkIndex == m.chunkIndex {
				end++
			}
			count := end - start
			start = end
			offset := m.chunkIndex - centerChunk
			if index, ok := candidates[m.sourceRow]; ok {
				existing := &ordered[index]
				existing.hitCount += count
				if ragBetterContextProvenance(hitRank, offset, hitIdx, existing) {
					existing.hitRank = hitRank
					existing.offset = offset
					existing.hitIndex = hitIdx
				}
				continue
			}
			candidates[m.sourceRow] = len(ordered)
			ordered = append(ordered, ragContextCandidate{
				context:  m,
				docID:    docID,
				hitRank:  hitRank,
				offset:   offset,
				hitIndex: hitIdx,
				hitCount: count,
			})
		}
	}
	if compact := hits.compactHits; compact != nil {
		// RAG_SEARCH produces physical source-row IDs. Read the two values
		// context expansion needs directly from those rows rather than first
		// formatting a ResultSet Row and hashing its column names. This is
		// intentionally cache-independent and also avoids a Row map per hit.
		if compact.docIndex >= 0 && compact.chunkIndex >= 0 {
			for hitIdx, rowIndex := range compact.rowIndexes {
				raw := compact.table.Rows[rowIndex]
				if compact.docIndex >= len(raw) || compact.chunkIndex >= len(raw) {
					continue
				}
				centerChunk, err := toInt(raw[compact.chunkIndex])
				if err != nil {
					continue
				}
				addHit(raw[compact.docIndex], centerChunk, hitIdx+1, hitIdx)
			}
		}
	} else {
		hitDocument := hits.outputColumn(hitDocCol)
		hitChunk := hits.outputColumn(hitChunkCol)
		hitRanks := [...]ragOutputColumn{
			hits.outputColumn("_rrf_rank"), hits.outputColumn("_vec_rank"),
			hits.outputColumn("_hit_rank"), hits.outputColumn("rank"),
		}
		for hitIdx := 0; hitIdx < hits.len(); hitIdx++ {
			docID, ok := hitDocument.value(hits, hitIdx)
			if !ok {
				// Column presence is validated up front by the caller (see
				// RAGContextFromTableFunc.Execute) against every current caller's
				// hit set; a row that still lacks it is skipped rather than
				// aborting the whole expansion, since this helper has no error
				// return.
				continue
			}
			chunkVal, ok := hitChunk.value(hits, hitIdx)
			if !ok {
				continue
			}
			centerChunk, err := toInt(chunkVal)
			if err != nil {
				continue
			}
			hitRank := hitIdx + 1
			for _, rankColumn := range hitRanks {
				if value, ok := rankColumn.value(hits, hitIdx); ok {
					if rank, err := toInt(value); err == nil {
						hitRank = rank
						break
					}
				}
			}
			addHit(docID, centerChunk, hitRank, hitIdx)
		}
	}

	sort.Sort(ragContextCandidatesAsc(ordered))

	out := make([]Row, 0, len(ordered))
	for rank, candidate := range ordered {
		r := source.outputRow(candidate.context.sourceRow)
		r["_hit_rank"] = candidate.hitRank
		r["_context_offset"] = candidate.offset
		r["_context_rank"] = rank + 1
		r["_context_hits"] = candidate.hitCount
		out = append(out, r)
	}
	return &ResultSet{Cols: cols, Rows: out}
}

type ragSource struct {
	cols []string
	// lowerCols is cols lower-cased once at construction, for the tableSource
	// path only (see ragSourceFromTable). outputRow is called once per
	// emitted context/hit row, and cols is loop-invariant across all of
	// them, so ToLower-ing it per (row, column) pair there redid the same
	// string conversion for every context row returned.
	lowerCols   []string
	rows        []Row // CTE result rows
	rawRows     [][]any
	columnIdx   map[string]int
	tableSource bool
	compactHits *ragCompactHits
	// tenant and table identify a named-table source so its neighbor-chunk
	// index can be cached and invalidated by table.Version. Both are zero for
	// CTE and in-memory sources, which are per-query values with no stable
	// identity to cache under.
	tenant string
	table  *storage.Table
	// rowFilter retains physical row identities for authorization-restricted
	// table sources. That lets context rows address rawRows directly and makes
	// the filtered neighbor index cacheable without copying and renumbering a
	// compact rawRows slice on every query.
	rowFilter *ragRowFilter
}

// ragCompactHits is RAG_SEARCH's private hand-off into neighbor expansion.
// It stores selected physical rows, so no ResultSet Row maps are needed merely
// to recover doc ID, chunk index, and final retrieval order.
type ragCompactHits struct {
	table      *storage.Table
	rowIndexes []int
	docIndex   int
	chunkIndex int
}

type ragContextRow struct {
	sourceRow  int
	chunkIndex int
}

// ragContextIndex groups chunks by document and keeps each group in chunk
// order. RAG_CONTEXT_FROM builds it once per source instead of scanning the
// entire source for every retrieval hit.
type ragContextIndex struct {
	byDocument    map[ragDocumentKey][]ragContextRow
	retainedBytes uint64 // estimated directory, document identifiers and chunk storage
}

// ragDocumentKey is comparable without allocating for the text document IDs
// that dominate RAG datasets. Integers stay exact, and integral float64 IDs
// share their key only when they represent that integer exactly.
type ragDocumentKey struct {
	kind    uint8
	text    string
	number  float64
	integer int64
}

const ragDocumentBinaryKind = 6

const (
	ragContextDirectoryBytes    = 64 // map header
	ragContextDocumentSlotBytes = 2 * uint64(unsafe.Sizeof(ragDocumentKey{})+unsafe.Sizeof([]ragContextRow(nil))+8)
	ragContextChunkBytes        = uint64(unsafe.Sizeof(ragContextRow{}))
)

// Approximate map slots and slack, strings reachable through document keys,
// and the full backing capacity of the chunk slice. A text key may share
// its bytes with a source row.
func ragContextDocumentBytes(document ragDocumentKey, chunks []ragContextRow) uint64 {
	return ragContextDocumentSlotBytes + uint64(len(document.text)) + uint64(cap(chunks))*ragContextChunkBytes
}

func (index *ragContextIndex) addRetainedBytes(bytes uint64) {
	if bytes > math.MaxUint64-index.retainedBytes {
		index.retainedBytes = math.MaxUint64
		return
	}
	index.retainedBytes += bytes
}

type ragContextKey struct {
	document   ragDocumentKey
	chunkIndex int
}

type ragContextCandidate struct {
	context  ragContextRow
	docID    any
	hitRank  int
	offset   int
	hitIndex int
	hitCount int
}

// ragContextCandidatesAsc sorts the contiguous candidate buffer in place.
type ragContextCandidatesAsc []ragContextCandidate

func (s ragContextCandidatesAsc) Len() int { return len(s) }
func (s ragContextCandidatesAsc) Less(i, j int) bool {
	left, right := s[i], s[j]
	if left.hitRank != right.hitRank {
		return left.hitRank < right.hitRank
	}
	if left.hitIndex != right.hitIndex {
		return left.hitIndex < right.hitIndex
	}
	if left.offset != right.offset {
		return left.offset < right.offset
	}
	return ragContextKeyLess(ragContextIdentity(left.docID, left.context.chunkIndex), ragContextIdentity(right.docID, right.context.chunkIndex))
}
func (s ragContextCandidatesAsc) Swap(i, j int) { s[i], s[j] = s[j], s[i] }

// sortRagContextRows keeps source order when chunk positions tie. The typed
// sorter also avoids boxing each document's slice for sort.Interface.
func sortRagContextRows(rows []ragContextRow) {
	if len(rows) < 2 {
		return
	}
	slices.SortStableFunc(rows, func(a, b ragContextRow) int {
		return cmp.Compare(a.chunkIndex, b.chunkIndex)
	})
}

func ragStringArg(env ExecEnv, args []Expr, row Row, idx int, name string) (string, error) {
	val, err := evalExpr(env, args[idx], row)
	if err != nil {
		return "", fmt.Errorf("RAG %s: %w", name, err)
	}
	s, ok := val.(string)
	if !ok {
		return "", fmt.Errorf("RAG %s must be a string, got %T", name, val)
	}
	return s, nil
}

func ragIntArg(env ExecEnv, args []Expr, row Row, idx int, name string) (int, error) {
	val, err := evalExpr(env, args[idx], row)
	if err != nil {
		return 0, fmt.Errorf("RAG %s: %w", name, err)
	}
	n, err := toInt(val)
	if err != nil {
		return 0, fmt.Errorf("RAG %s: %w", name, err)
	}
	return n, nil
}

func ragLoadSource(env ExecEnv, name string) (ragSource, error) {
	if env.ctes != nil {
		for cteName, rs := range env.ctes {
			if strings.EqualFold(cteName, name) {
				return ragSource{cols: rs.Cols, rows: rs.Rows}, nil
			}
		}
	}

	tenant := env.tenant
	if tenant == "" {
		tenant = "default"
	}
	table, err := env.db.Get(tenant, name)
	if err != nil {
		return ragSource{}, fmt.Errorf("RAG source %q not found: %w", name, err)
	}
	return ragSourceFromTable(tenant, table), nil
}

// ragSourceFromTable builds the direct physical-table source used by a
// retrieval that already resolved its table through DB.Get. RAG_SEARCH uses
// this rather than ragLoadSource for its optional context phase: a CTE with
// the same name can shadow a table in ragLoadSource, but it was never the
// source that VEC_SEARCH/FTS_SEARCH ranked and its row IDs cannot safely be
// combined with a pre_filter resolved against the real table.
func ragSourceFromTable(tenant string, table *storage.Table) ragSource {
	cols := colNames(table.Cols)
	columnIdx := make(map[string]int, len(table.Cols))
	lowerCols := make([]string, len(table.Cols))
	for i, col := range table.Cols {
		lower := strings.ToLower(col.Name)
		columnIdx[lower] = i
		lowerCols[i] = lower
	}
	return ragSource{cols: cols, lowerCols: lowerCols, rawRows: table.Rows, columnIdx: columnIdx, tableSource: true,
		tenant: tenant, table: table}
}

func (source ragSource) len() int {
	if source.compactHits != nil {
		return len(source.compactHits.rowIndexes)
	}
	if source.tableSource {
		return len(source.rawRows)
	}
	return len(source.rows)
}

func (source ragSource) value(rowIndex int, col string) (any, bool) {
	if !source.tableSource {
		return ragValue(source.rows[rowIndex], col)
	}
	columnIndex, ok := source.columnIdx[strings.ToLower(col)]
	if !ok || columnIndex >= len(source.rawRows[rowIndex]) {
		return nil, false
	}
	return source.rawRows[rowIndex][columnIndex], true
}

func (source ragSource) outputRow(rowIndex int) Row {
	if !source.tableSource {
		return ragCopyOutputRow(source.cols, source.rows[rowIndex])
	}
	out := make(Row, len(source.cols)+3)
	raw := source.rawRows[rowIndex]
	for i, key := range source.lowerCols {
		if i < len(raw) {
			out[key] = raw[i]
		} else {
			out[key] = nil
		}
	}
	return out
}

// ragOutputColumn reads one value with outputRow's projection semantics,
// without copying every hit column merely to recover its document and rank.
// A declared but missing cell is NULL; undeclared keys in a CTE Row are hidden.
type ragOutputColumn struct {
	index int
	name  string
}

func (source ragSource) outputColumn(name string) ragOutputColumn {
	column := ragOutputColumn{index: -1}
	lower := strings.ToLower(name)
	if source.tableSource {
		if index, ok := source.columnIdx[lower]; ok {
			return ragOutputColumn{index: index, name: source.cols[index]}
		}
	} else {
		for i, candidate := range source.cols {
			if strings.ToLower(candidate) == lower {
				// outputRow retains the last projection with the same map key.
				column = ragOutputColumn{index: i, name: candidate}
			}
		}
	}
	if column.index >= 0 {
		return column
	}
	// Match ragValue's Unicode case-fold fallback only when the normalized
	// key is absent; an exact key takes precedence over an equivalent name.
	for i, candidate := range source.cols {
		key := strings.ToLower(candidate)
		if strings.EqualFold(key, name) {
			// outputRow overwrites a normalized key with its final projection.
			// Resolve that same projection when a Unicode fold (such as s/ſ)
			// found the key, rather than returning its first physical column.
			for j := len(source.cols) - 1; j > i; j-- {
				if strings.ToLower(source.cols[j]) == key {
					i = j
					break
				}
			}
			return ragOutputColumn{index: i, name: source.cols[i]}
		}
	}
	return column
}

func (column ragOutputColumn) value(source ragSource, rowIndex int) (any, bool) {
	if column.index < 0 {
		return nil, false
	}
	if source.tableSource {
		if column.index < len(source.rawRows[rowIndex]) {
			return source.rawRows[rowIndex][column.index], true
		}
		return nil, true
	}
	value, _ := ragValue(source.rows[rowIndex], column.name)
	return value, true
}

func ragFindContextRows(source ragSource, docCol, chunkCol string, docID any, centerChunk, before, after int) []ragContextRow {
	// Reuse an index warmed by hybrid/multi-hit retrieval, while retaining
	// the cheaper direct scan for a one-off lookup against a cold table.
	if source.tableSource && source.table != nil {
		if index, ok := cachedRAGContextIndex(source, ragContextCacheKey(source, docCol, chunkCol)); ok {
			return index.find(docID, centerChunk, before, after)
		}
	}
	minChunk, maxChunk := ragContextBounds(centerChunk, before, after)
	// Reserve at most the source size, without overflowing for wide windows.
	capacity := min(source.len(), before)
	capacity += min(source.len()-capacity, after)
	if capacity < source.len() {
		capacity++
	}
	matches := make([]ragContextRow, 0, capacity)

	// RAG_CONTEXT normally receives a named table. Resolve its two column
	// positions once, then read raw row cells directly: source.value lowercases
	// and hashes both column names on every row, which turns a small neighbor
	// lookup into tens of thousands of string/map operations on a large corpus.
	// The CTE/in-memory path below retains source.value because its Row maps do
	// not have stable physical column positions.
	if source.tableSource {
		docIdx, docOK := source.columnIdx[strings.ToLower(docCol)]
		chunkIdx, chunkOK := source.columnIdx[strings.ToLower(chunkCol)]
		if !docOK || !chunkOK {
			return matches
		}
		for rowIndex, raw := range source.rawRows {
			if docIdx >= len(raw) || chunkIdx >= len(raw) {
				continue
			}
			docVal := raw[docIdx]
			if !ragContextDocumentsEqual(docVal, docID) {
				continue
			}
			chunkIndex, err := toInt(raw[chunkIdx])
			if err != nil || chunkIndex < minChunk || chunkIndex > maxChunk {
				continue
			}
			matches = append(matches, ragContextRow{sourceRow: rowIndex, chunkIndex: chunkIndex})
		}
		sortRagContextRows(matches)
		return matches
	}

	for rowIndex := 0; rowIndex < source.len(); rowIndex++ {
		docVal, ok := source.value(rowIndex, docCol)
		if !ok || !ragContextDocumentsEqual(docVal, docID) {
			continue
		}
		chunkVal, ok := source.value(rowIndex, chunkCol)
		if !ok {
			continue
		}
		chunkIndex, err := toInt(chunkVal)
		if err != nil || chunkIndex < minChunk || chunkIndex > maxChunk {
			continue
		}
		matches = append(matches, ragContextRow{sourceRow: rowIndex, chunkIndex: chunkIndex})
	}
	sortRagContextRows(matches)
	return matches
}

func ragBuildContextIndex(source ragSource, docCol, chunkCol string) ragContextIndex {
	contexts := ragContextIndex{
		byDocument:    make(map[ragDocumentKey][]ragContextRow),
		retainedBytes: ragContextDirectoryBytes,
	}
	var lastBinaryID string
	addChunk := func(docID any, row ragContextRow) {
		var key ragDocumentKey
		if binaryID, ok := docID.([]byte); ok {
			// Compare without copying when adjacent chunks share an ID.
			// A new key owns its bytes independently of the source rows.
			if lastBinaryID != string(binaryID) {
				lastBinaryID = string(binaryID)
			}
			key = ragDocumentKey{kind: ragDocumentBinaryKind, text: lastBinaryID}
		} else {
			key = ragContextDocumentKey(docID)
		}
		// Unsupported values and NaN never match a document lookup.
		if key.kind != 0 && !math.IsNaN(key.number) {
			contexts.byDocument[key] = append(contexts.byDocument[key], row)
		}
	}

	if source.tableSource {
		// Resolve the two column positions once rather than per cell.
		// source.value lower-cases the column name and hashes it on every call,
		// so scanning a 20,000-row corpus for two columns cost 40,000
		// strings.ToLower calls and 40,000 map lookups before reading any data.
		docIdx, docOK := source.columnIdx[strings.ToLower(docCol)]
		chunkIdx, chunkOK := source.columnIdx[strings.ToLower(chunkCol)]
		if !docOK || !chunkOK {
			// Same outcome as the generic loop below, which would skip every row.
			return contexts
		}
		appendRow := func(rowIndex int) {
			if rowIndex < 0 || rowIndex >= len(source.rawRows) {
				return
			}
			raw := source.rawRows[rowIndex]
			if docIdx >= len(raw) || chunkIdx >= len(raw) {
				return
			}
			chunkIndex, err := toInt(raw[chunkIdx])
			if err != nil {
				return
			}
			addChunk(raw[docIdx], ragContextRow{sourceRow: rowIndex, chunkIndex: chunkIndex})
		}
		if source.rowFilter == nil {
			for rowIndex := range source.rawRows {
				appendRow(rowIndex)
			}
		} else {
			for _, rowIndex := range source.rowFilter.rows {
				appendRow(rowIndex)
			}
		}
		contexts.finishBuild()
		return contexts
	}

	for rowIndex := 0; rowIndex < source.len(); rowIndex++ {
		docVal, ok := source.value(rowIndex, docCol)
		if !ok {
			continue
		}
		chunkVal, ok := source.value(rowIndex, chunkCol)
		if !ok {
			continue
		}
		chunkIndex, err := toInt(chunkVal)
		if err != nil {
			continue
		}
		addChunk(docVal, ragContextRow{sourceRow: rowIndex, chunkIndex: chunkIndex})
	}

	contexts.finishBuild()
	return contexts
}

// Extend only unrestricted physical-table indexes: an ACL's authorized rows
// can change on append and require their own version-scoped rebuild. Clone the
// directory and touched document slices so readers of the prior index retain
// an immutable snapshot. Untouched documents keep their existing chunk slices.
func ragExtendContextIndex(previous ragContextIndex, source ragSource, docCol, chunkCol string, start int) ragContextIndex {
	if start == len(source.rawRows) {
		return previous
	}
	tail := source
	tail.rawRows = source.rawRows[start:]
	delta := ragBuildContextIndex(tail, docCol, chunkCol)
	if len(delta.byDocument) == 0 {
		return previous
	}
	index := previous
	index.byDocument = maps.Clone(previous.byDocument)
	for key, added := range delta.byDocument {
		for i := range added {
			added[i].sourceRow += start
		}
		existing, found := previous.byDocument[key]
		merged := mergeRAGContextRows(existing, added)
		index.byDocument[key] = merged
		// A saturated estimate cannot be decremented accurately. Keep it
		// conservative until this index is rebuilt.
		if index.retainedBytes != math.MaxUint64 {
			if found {
				index.retainedBytes -= ragContextDocumentBytes(key, existing)
			}
			index.addRetainedBytes(ragContextDocumentBytes(key, merged))
		}
	}
	return index
}

// Both inputs are already sorted. Keep older rows ahead of new rows at the
// same chunk position and leave the published index's slices untouched.
func mergeRAGContextRows(existing, added []ragContextRow) []ragContextRow {
	if len(existing) == 0 {
		return added
	}
	chunks := make([]ragContextRow, len(existing)+len(added))
	prefix := len(existing)
	if existing[prefix-1].chunkIndex > added[0].chunkIndex {
		prefix = sort.Search(prefix, func(i int) bool { return existing[i].chunkIndex > added[0].chunkIndex })
	}
	copy(chunks, existing[:prefix])
	out := chunks[prefix:]
	existing = existing[prefix:]
	for len(existing) > 0 && len(added) > 0 {
		if existing[0].chunkIndex <= added[0].chunkIndex {
			out[0], existing = existing[0], existing[1:]
		} else {
			out[0], added = added[0], added[1:]
		}
		out = out[1:]
	}
	n := copy(out, existing)
	copy(out[n:], added)
	return chunks
}

// finishBuild orders chunks for binary search and counts the retained bytes
// in the same pass over documents.
func (index *ragContextIndex) finishBuild() {
	for document, chunks := range index.byDocument {
		sortRagContextRows(chunks)
		index.addRetainedBytes(ragContextDocumentBytes(document, chunks))
	}
}

// ragContextBounds saturates a validated non-negative window at the integer
// limits. Wrapping would invert the range and can panic in the indexed lookup.
func ragContextBounds(center, before, after int) (lower, upper int) {
	const maxInt = int(^uint(0) >> 1)
	const minInt = -maxInt - 1
	lower, upper = minInt, maxInt
	if center >= minInt+before {
		lower = center - before
	}
	if center <= maxInt-after {
		upper = center + after
	}
	return lower, upper
}

func (idx ragContextIndex) find(docID any, centerChunk, before, after int) []ragContextRow {
	return idx.findDocument(ragContextDocumentKey(docID), centerChunk, before, after)
}

func (idx ragContextIndex) findDocument(document ragDocumentKey, centerChunk, before, after int) []ragContextRow {
	chunks := idx.byDocument[document]
	if len(chunks) == 0 {
		return nil
	}
	minChunk, maxChunk := ragContextBounds(centerChunk, before, after)
	start := sort.Search(len(chunks), func(i int) bool { return chunks[i].chunkIndex >= minChunk })
	end := sort.Search(len(chunks), func(i int) bool { return chunks[i].chunkIndex > maxChunk })
	if start == end {
		return nil
	}
	return chunks[start:end]
}

func ragContextDocumentKey(docID any) ragDocumentKey {
	switch v := docID.(type) {
	case nil:
		return ragDocumentKey{kind: 1}
	case int:
		return ragDocumentKey{kind: 2, integer: int64(v)}
	case int64:
		return ragDocumentKey{kind: 2, integer: v}
	case float64:
		if v >= -0x1p63 && v < 0x1p63 && math.Trunc(v) == v {
			return ragDocumentKey{kind: 2, integer: int64(v)}
		}
		return ragDocumentKey{kind: 5, number: v}
	case string:
		return ragDocumentKey{kind: 3, text: v}
	case []byte:
		return ragDocumentKey{kind: ragDocumentBinaryKind, text: string(v)}
	case bool:
		if v {
			return ragDocumentKey{kind: 4, integer: 1}
		}
		return ragDocumentKey{kind: 4}
	default:
		return ragDocumentKey{}
	}
}

// Context identity must be transitive for indexed lookup and deduplication.
// Converting an integer to float64 before comparison can equate two distinct
// BIGINT IDs with the same rounded float. Use the same exact keys for the
// direct scan and the index so warming cannot change the returned context.
func ragContextDocumentsEqual(left, right any) bool {
	switch left.(type) {
	case int, int64, float64:
		return ragContextDocumentKey(left) == ragContextDocumentKey(right)
	default:
		return rawEqual(left, right)
	}
}

func ragContextIdentity(docID any, chunkIndex int) ragContextKey {
	return ragContextKey{document: ragContextDocumentKey(docID), chunkIndex: chunkIndex}
}

func ragContextKeyLess(left, right ragContextKey) bool {
	a, b := left.document, right.document
	aKind, bKind := a.kind, b.kind
	if aKind == 5 {
		aKind = 2
	}
	if bKind == 5 {
		bKind = 2
	}
	if aKind != bKind {
		return aKind < bKind
	}
	if aKind == 2 && a != b {
		return ragContextNumericKeyLess(a, b)
	}
	if a.text != b.text {
		return a.text < b.text
	}
	if a.integer != b.integer {
		return a.integer < b.integer
	}
	return left.chunkIndex < right.chunkIndex
}

func ragContextNumericKeyLess(a, b ragDocumentKey) bool {
	if a.kind == 2 && b.kind == 2 {
		return a.integer < b.integer
	}
	if a.kind == 5 && b.kind == 5 {
		return a.number < b.number || !math.IsNaN(a.number) && math.IsNaN(b.number)
	}
	if a.kind == 5 {
		return !ragContextNumericKeyLess(b, a)
	}
	// b is fractional or outside int64's range. Compare without rounding a
	// large integer first, particularly at float64(math.MaxInt64) == 2^63.
	if b.number >= 0x1p63 || math.IsNaN(b.number) {
		return true
	}
	if b.number < -0x1p63 {
		return false
	}
	whole := int64(b.number)
	if a.integer != whole {
		return a.integer < whole
	}
	return float64(a.integer) < b.number
}

func ragBetterContextProvenance(hitRank, offset, hitIndex int, current *ragContextCandidate) bool {
	if hitRank != current.hitRank {
		return hitRank < current.hitRank
	}
	if absInt(offset) != absInt(current.offset) {
		return absInt(offset) < absInt(current.offset)
	}
	return hitIndex < current.hitIndex
}

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

func ragValue(row Row, col string) (any, bool) {
	lower := strings.ToLower(col)
	if v, ok := row[lower]; ok {
		return v, true
	}
	for k, v := range row {
		if strings.EqualFold(k, col) {
			return v, true
		}
	}
	return nil, false
}

func ragCopyOutputRow(cols []string, src Row) Row {
	out := make(Row, len(cols)+3)
	for _, col := range cols {
		key := strings.ToLower(col)
		if v, ok := ragValue(src, col); ok {
			out[key] = v
		} else {
			out[key] = nil
		}
	}
	return out
}

// ragHitRank resolves a retrieval hit's rank for context-expansion provenance
// ordering. _rrf_rank is checked before _vec_rank: a RAG_SEARCH hybrid-mode
// hit set can carry both (a row matched by the vector pass keeps its partial
// _vec_rank alongside the final fused _rrf_rank), and _rrf_rank — reflecting
// the combined vector+text ranking — is the more authoritative signal for a
// hybrid hit set. Callers whose rows never carry "_rrf_rank" (every existing
// RAG_CONTEXT_FROM caller before RAG_SEARCH) are unaffected: the lookup for
// that column simply never matches, falling through exactly as before.
func ragHitRank(hit Row, fallback int) int {
	for _, col := range []string{"_rrf_rank", "_vec_rank", "_hit_rank", "rank"} {
		if v, ok := ragValue(hit, col); ok {
			if n, err := toInt(v); err == nil {
				return n
			}
		}
	}
	return fallback
}

func init() {
	RegisterTableFunc(&RAGContextTableFunc{})
	RegisterTableFunc(&RAGContextFromTableFunc{})
}
