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
	return pb.readRows(context.Background(), tableRoot, name, ids, pb.config.CompactIntegerRows, decodeJSON)
}

// ReadTableRows resolves IDs from a table scan, preserving unique integer keys.
func (pb *PageBackend) ReadTableRows(ctx context.Context, tableRoot PageID, name string, ids []int64, hasUnique bool) ([][]any, error) {
	return pb.readRows(ctx, tableRoot, name, ids, pb.config.CompactIntegerRows || hasUnique, nil)
}

func (pb *PageBackend) readRows(ctx context.Context, tableRoot PageID, name string, ids []int64, exactIntegers bool, decodeJSON func(string) (any, bool)) ([][]any, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	lookup := NewBTree(pb.pager, tableRoot).rowLookup(ids)
	defer lookup.finishRowLookup()
	rows := make([][]any, len(ids))
	for i, id := range ids {
		if i != 0 && i%64 == 0 && ctx != nil && ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		_, err := lookup.visitIndexedRow(id, name, nil, func(encoded []byte, owned bool) error {
			row, err := unmarshalRowWithJSON(encoded, !owned, nil, exactIntegers, decodeJSON)
			rows[i] = row
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("read row %d from index %s: %w", id, name, err)
		}
	}
	return rows, nil
}
