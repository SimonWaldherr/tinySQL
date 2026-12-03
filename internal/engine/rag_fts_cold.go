package engine

import (
	"context"
	"strings"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const (
	ragColdFTSMaxRows       = 32
	ragColdFTSMinCorpusRows = 1024
	ragColdFTSMaxTextBytes  = 64 << 10
	ragColdFTSMaxKeyBytes   = 1 << 10
	ragColdFTSCacheEntries  = 128
)

// Retain only ranked hits and their versioned authorization identity. The
// temporary token and posting arenas are private to the first request.
var ragColdFTSCache = struct {
	sync.RWMutex
	hits map[ragFilteredFTSQueryCacheKey][]ftsScored
}{hits: make(map[ragFilteredFTSQueryCacheKey][]ftsScored)}

// ragColdFTSResults serves a narrow ACL without building the shared corpus.
// The caller has already checked for a warm shared document cache.
func ragColdFTSResults(ctx context.Context, table *storage.Table, colsKey, query string, k int, cols []int, filter *ragRowFilter) ([]ftsScored, bool, error) {
	if k <= 0 || len(table.Rows) < ragColdFTSMinCorpusRows || len(filter.rows) > ragColdFTSMaxRows || len(query) > ragColdFTSMaxKeyBytes-len(colsKey) {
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
	var storageRows [ragColdFTSMaxRows][]any
	rows := storageRows[:len(filter.rows)]
	if !ragColdFTSRows(rows, table, cols, filter.rows) {
		return nil, false, nil
	}

	node := parseCachedFTSQuery(query)
	if node != nil {
		local := storage.Table{Rows: rows}
		var index storage.FTSIndex
		ftsExtendPersistent(&local, cols, &index)
		cache := ftsCacheFromPersistent(&local, &index)
		node = ftsExpandQuery(node, cache.postings)
		node = ftsBindIDF(node, ftsIDFLookup(cache), cache.termIDs)
		// Use the same document scorer as the small allowed-row path on a
		// shared index. Compact IDs preserve order and map back to source rows.
		heap, err := ftsScanRange(ctx, cache, node, nil, nil, false, 0, len(rows), len(rows))
		if err != nil {
			return nil, true, err
		}
		hits = ftsTopKFromHeap(&heap, len(rows))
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
	} else if table.Version == key.version {
		evictOverCap(ragColdFTSCache.hits, ragColdFTSCacheEntries)
		key.query = strings.Clone(query)
		ragColdFTSCache.hits[key] = hits
	}
	ragColdFTSCache.Unlock()
	n := min(k, len(hits))
	return hits[:n:n], true, nil
}

func ragColdFTSRows(rows [][]any, table *storage.Table, cols, allowed []int) bool {
	remaining := ragColdFTSMaxTextBytes
	for i, rowID := range allowed {
		if uint(rowID) >= uint(len(table.Rows)) || i > 0 && rowID <= allowed[i-1] {
			return false
		}
		row := table.Rows[rowID]
		for _, col := range cols {
			if col >= len(row) || row[col] == nil {
				continue
			}
			value, ok := row[col].(string)
			if !ok || len(value) > remaining {
				return false
			}
			remaining -= len(value)
		}
		rows[i] = row
	}
	return true
}
