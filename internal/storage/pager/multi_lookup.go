package pager

import (
	"context"
	"fmt"
)

// ResolveUniqueKeys probes a stable index root. The caller encodes one key
// at a time into reusable scratch space and keeps the table stable until all
// row batches have been read. No pages stay pinned between calls.
func (pb *PageBackend) ResolveUniqueKeys(ctx context.Context, indexRoot PageID, name string, count, maxHits int, keyAt func([]byte, int) []byte) ([]int64, error) {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	lookup := btreeLeafLookup{tree: *NewBTree(pb.pager, indexRoot)}
	defer lookup.close()
	ids := make([]int64, 0, min(count, maxHits))
	var key []byte
	for i := 0; i < count && len(ids) < maxHits; i++ {
		if i%64 == 0 && ctx != nil && ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		key = keyAt(key[:0], i)
		id, found, err := lookup.resolveUniqueKey(key, name)
		if err != nil {
			return nil, err
		}
		if found {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// ReadIndexRows follows a batch of physical locators in caller order. Inline
// BLOBs are detached before the lookup releases its current leaf.
func (pb *PageBackend) ReadIndexRows(tableRoot PageID, name string, ids []int64, decodeJSON func(string) (any, bool)) ([][]any, error) {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	lookup := btreeLeafLookup{tree: *NewBTree(pb.pager, tableRoot)}
	defer lookup.close()
	rows := make([][]any, len(ids))
	for i, id := range ids {
		_, err := lookup.visitIndexedRow(id, name, nil, func(encoded []byte, owned bool) error {
			row, err := unmarshalRowWithJSON(encoded, !owned, nil, pb.config.CompactIntegerRows, decodeJSON)
			rows[i] = row
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("read row %d from index %s: %w", id, name, err)
		}
	}
	return rows, nil
}
