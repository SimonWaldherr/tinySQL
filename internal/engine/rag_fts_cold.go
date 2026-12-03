package engine

import (
	"context"
	"strings"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const (
	ragColdFTSMaxRows              = 32
	ragColdFTSMinCorpusRows        = 1024
	ragColdFTSMaxTextBytes         = 64 << 10
	ragColdFTSMaxKeyBytes          = 1 << 10
	ragColdFTSCacheEntries         = 128
	ragColdFTSMaxTerms             = 8
	ragColdFTSLiteralMaxRows       = 1024
	ragColdFTSLiteralMaxCorpusPart = 16
	ragColdFTSLiteralMaxTextBytes  = 1 << 20
	ragColdFTSLiteralMaxHits       = 64
)

// Retain only ranked hits and their versioned authorization identity. The
// temporary token and posting arenas are private to the first request.
var ragColdFTSCache = struct {
	sync.RWMutex
	hits map[ragFilteredFTSQueryCacheKey][]ftsScored
}{hits: make(map[ragFilteredFTSQueryCacheKey][]ftsScored)}

// ragColdFTSResults scores a limited authorization set without building
// the shared corpus. The caller has already checked for a warm cache.
func ragColdFTSResults(ctx context.Context, table *storage.Table, colsKey, query string, k int, cols []int, filter *ragRowFilter) ([]ftsScored, bool, error) {
	if k <= 0 || len(table.Rows) < ragColdFTSMinCorpusRows || len(query) > ragColdFTSMaxKeyBytes-len(colsKey) {
		return nil, false, nil
	}
	count := len(filter.rows)
	medium := count > ragColdFTSMaxRows
	if medium && (count > min(ragColdFTSLiteralMaxRows, len(table.Rows)/ragColdFTSLiteralMaxCorpusPart) || k > ragColdFTSLiteralMaxHits) {
		return nil, false, nil
	}
	if err := checkCtx(ctx); err != nil {
		return nil, true, err
	}
	key := ragFilteredFTSQueryCacheKey{table: table, version: table.Version, cols: colsKey, query: query, filter: filter}
	ragColdFTSCache.RLock()
	hits, cached := ragColdFTSCache.hits[key]
	ragColdFTSCache.RUnlock()
	if cached {
		n := min(k, len(hits))
		return hits[:n:n], true, nil
	}

	// An existing persistent index can rehydrate or follow updates. Leave it
	// with the table's usual lifecycle even when its process-local cache is cold.
	table.DerivedLock()
	shared := table.FTSIndexes[colsKey] != nil
	table.DerivedUnlock()
	if shared {
		return nil, false, nil
	}

	node := parseCachedFTSQuery(query)
	var termIDs map[string]int32
	if node != nil {
		termIDs = make(map[string]int32, ragColdFTSMaxTerms)
		if !ragColdFTSLiteralTerms(node, termIDs) {
			if medium {
				return nil, false, nil
			}
			termIDs = nil
		}
	}
	var storageRows [ragColdFTSMaxRows][]any
	rows := storageRows[:]
	limit, textBytes := count, ragColdFTSMaxTextBytes
	if medium {
		rows = make([][]any, count)
		limit = min(count, ragColdFTSLiteralMaxHits)
		textBytes = ragColdFTSLiteralMaxTextBytes
	}
	rows = rows[:count]
	if !ragColdFTSRows(rows, table, cols, filter.rows, textBytes) {
		return nil, false, nil
	}
	if node != nil {
		var err error
		hits, err = ragColdFTSHits(ctx, node, rows, cols, termIDs, limit)
		if err != nil {
			return nil, true, err
		}
		for i := range hits {
			hits[i].rowIdx = filter.rows[hits[i].rowIdx]
		}
	}
	if err := checkCtx(ctx); err != nil {
		return nil, true, err
	}
	ragColdFTSCache.Lock()
	if prior, exists := ragColdFTSCache.hits[key]; exists {
		hits = prior
	} else if table.Version == key.version && filter.mayRetainIn(ragColdFTSFilterDependent) {
		evictOverCap(ragColdFTSCache.hits, ragColdFTSCacheEntries)
		key.query = strings.Clone(query)
		ragColdFTSCache.hits[key] = hits
	}
	ragColdFTSCache.Unlock()
	n := min(k, len(hits))
	return hits[:n:n], true, nil
}

func ragColdFTSHits(ctx context.Context, node *ftsQueryNode, rows [][]any, cols []int, termIDs map[string]int32, limit int) ([]ftsScored, error) {
	var cache ftsDocCacheEntry
	var idf ftsIDFFunc
	if termIDs != nil {
		var err error
		cache, idf, err = ragColdFTSLiteralCache(ctx, rows, cols, termIDs)
		if err != nil {
			return nil, err
		}
	} else {
		// Phrases need token order. Wildcards need the authorized dictionary.
		local := storage.Table{Rows: rows}
		var index storage.FTSIndex
		ftsExtendPersistent(&local, cols, &index)
		cache = ftsCacheFromPersistent(&local, &index)
		node = ftsExpandQuery(node, cache.postings)
		idf = ftsIDFLookup(cache)
	}
	node = ftsBindIDF(node, idf, cache.termIDs)
	// This is the same document scorer as the small allowed-row path on a
	// shared index. Compact IDs preserve order and map back to source rows.
	heap, err := ftsScanRange(ctx, cache, node, nil, nil, false, 0, len(rows), limit)
	if err != nil {
		return nil, err
	}
	return ftsTopKFromHeap(&heap, limit), nil
}

func ragColdFTSLiteralTerms(node *ftsQueryNode, termIDs map[string]int32) bool {
	if node == nil {
		return false
	}
	switch node.op {
	case "TERM":
		if _, exists := termIDs[node.term]; !exists {
			if len(termIDs) == ragColdFTSMaxTerms {
				return false
			}
			termIDs[node.term] = int32(len(termIDs))
		}
		return true
	case "AND", "OR":
		return ragColdFTSLiteralTerms(node.left, termIDs) && ragColdFTSLiteralTerms(node.right, termIDs)
	case "NOT":
		return ragColdFTSLiteralTerms(node.operand, termIDs)
	default:
		return false
	}
}

// Literal predicates only need their own term frequencies. All authorized
// tokens still count towards document length, including terms absent from
// the query. This gives the bound scorer the same BM25 inputs as the index.
func ragColdFTSLiteralCache(ctx context.Context, rows [][]any, cols []int, termIDs map[string]int32) (ftsDocCacheEntry, ftsIDFFunc, error) {
	const maxEntries = ragColdFTSMaxRows * ragColdFTSMaxTerms
	var docStorage [ragColdFTSMaxRows]ftsCachedDoc
	var ids, frequencies [maxEntries]int32
	var docFrequency [ragColdFTSMaxTerms]int
	cache := ftsDocCacheEntry{docs: docStorage[:], termIDs: termIDs, docTermIDs: ids[:0], docTermCounts: frequencies[:0]}
	if len(rows) > ragColdFTSMaxRows {
		cache.docs = make([]ftsCachedDoc, len(rows))
		slots := len(rows) * len(termIDs)
		cache.docTermIDs = make([]int32, 0, slots)
		cache.docTermCounts = make([]int32, 0, slots)
	}
	cache.docs = cache.docs[:len(rows)]
	totalTokens := 0
	for i, row := range rows {
		if err := checkCtx(ctx); err != nil {
			return ftsDocCacheEntry{}, nil, err
		}
		var counts [ragColdFTSMaxTerms]int32
		tokens := 0
		ftsVisitRowTokens(row, cols, func(term string) {
			tokens++
			if id, ok := termIDs[term]; ok {
				counts[id]++
			}
		})
		if tokens == 0 {
			continue
		}
		start := len(cache.docTermIDs)
		for id, count := range counts[:len(termIDs)] {
			if count > 0 {
				cache.docTermIDs = append(cache.docTermIDs, int32(id))
				cache.docTermCounts = append(cache.docTermCounts, count)
				docFrequency[id]++
			}
		}
		cache.docs[i] = ftsCachedDoc{TermStart: int32(start), TermCount: int32(len(cache.docTermIDs) - start), DocLen: float64(tokens), Valid: true}
		cache.numDocs++
		totalTokens += tokens
	}
	if cache.numDocs == 0 {
		return cache, nil, nil
	}
	numDocs := float64(cache.numDocs)
	cache.avgDocLen = float64(totalTokens) / numDocs
	return cache, func(term string) float64 {
		if id, ok := termIDs[term]; ok {
			return ftsBM25IDF(numDocs, docFrequency[id])
		}
		return 0
	}, nil
}

func ragColdFTSRows(rows [][]any, table *storage.Table, cols, allowed []int, remaining int) bool {
	for i, rowID := range allowed {
		if uint(rowID) >= uint(len(table.Rows)) || i > 0 && rowID <= allowed[i-1] {
			return false
		}
		row := table.Rows[rowID]
		rowRemaining := ragColdFTSMaxTextBytes
		for _, col := range cols {
			if col >= len(row) || row[col] == nil {
				continue
			}
			value, ok := row[col].(string)
			if !ok || len(value) > min(remaining, rowRemaining) {
				return false
			}
			remaining -= len(value)
			rowRemaining -= len(value)
		}
		rows[i] = row
	}
	return true
}
