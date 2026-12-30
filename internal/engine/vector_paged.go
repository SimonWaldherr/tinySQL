package engine

import (
	"context"
	"fmt"

	"github.com/SimonWaldherr/tinySQL/internal/engine/search"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// The two reads (ranking and fetching winners) must see the same row IDs.
// Restrict the optimization to immutable artifacts without a resident table.
func resolveVecSource(db *storage.DB, tenant string, a vecSearchArgs, compact bool) (*storage.Table, int, *storage.PagedIndexBackend, error) {
	if compact && a.indexMode == vecIndexFlat {
		if b, ok := db.Backend().(*storage.PagedIndexBackend); ok && b.IsReadOnly() {
			table, found, err := db.PagedIndexMetadata(tenant, a.tableName)
			if err != nil {
				return nil, 0, nil, fmt.Errorf("VEC_SEARCH: %w", err)
			}
			if found {
				col, err := table.ColIndex(a.colName)
				if err != nil {
					return nil, 0, nil, fmt.Errorf("VEC_SEARCH: %w", err)
				}
				return table, col, b, nil
			}
		}
	}
	table, col, err := vecSearchSource(db, tenant, a)
	return table, col, nil, err
}

func rankPagedVectors(ctx context.Context, b *storage.PagedIndexBackend, tenant string, col int, a vecSearchArgs, queryNorm float64, filter storage.VectorScanFilter) ([]vecScoredRow, error) {
	winners := newScoredHeap(a.k, 1024)
	distance := buildVecDistanceFunc(a.metric, a.queryVec, queryNorm)
	dims := len(a.queryVec)
	var scratch []float64
	err := b.ScanVectorColumn(ctx, tenant, a.tableName, col, dims, filter, func(id int, vec []float64, packed []byte, text string) {
		if packed != nil {
			if a.metric == "cosine" {
				if d, ok := search.PackedCosineDistance(packed, a.queryVec, queryNorm, &scratch); ok {
					pushAscendingVecTopK(winners, id, d, a.k)
				}
				return
			}
			if scratch == nil {
				scratch = make([]float64, dims)
			}
			if !search.DecodePackedVector(scratch, packed) {
				return
			}
			vec = scratch
		} else if vec == nil {
			var ok bool
			if vec, ok = vecRowValue(text); !ok || len(vec) != dims {
				return
			}
		}
		var norm float64
		if a.metric == "cosine" {
			norm = vectorL2Norm(vec)
		}
		if d, ok := distance(vec, norm); ok {
			pushAscendingVecTopK(winners, id, d, a.k)
		}
	})
	if err != nil {
		return nil, fmt.Errorf("VEC_SEARCH: %w", err)
	}
	hits := topKFromHeap(winners, a.k)
	finalizeVecScoredRows(a.metric, hits)
	return hits, nil
}

func readPagedWinners(ctx context.Context, b *storage.PagedIndexBackend, tenant string, schema *storage.Table, hits []vecScoredRow, projection *Select) (*storage.Table, error) {
	if err := checkCtx(ctx); err != nil {
		return nil, err
	}
	ids := make([]int64, len(hits))
	for i, hit := range hits {
		ids[i] = int64(hit.rowIdx)
	}
	var rows [][]any
	var err error
	var bound []retrievalSourceColumn
	if projection != nil {
		bound = bindRetrievalSourceColumns(schema, projection, nil, vecSourceMetadata, false)
	}
	if bound == nil {
		// A star or unresolved name needs the original rows for the general resolver.
		rows, err = b.ReadTableRows(ctx, tenant, schema.Name, ids)
	} else {
		columns := make([]bool, len(schema.Cols))
		width := 0
		for _, col := range bound {
			if col.index >= 0 {
				columns[col.index] = true
				width = max(width, col.index+1)
			}
		}
		rows = make([][]any, len(ids))
		if width > 0 {
			i := 0
			err = b.VisitStoredRows(ctx, tenant, schema.Name, ids, columns, func(_ int, row []any) (bool, error) {
				// Preserve missing trailing cells without retaining unbound columns.
				rows[i] = copyPagedProjection(row[:min(width, len(row))], columns)
				i++
				return true, nil
			})
		}
	}
	if err != nil {
		return nil, fmt.Errorf("VEC_SEARCH: %w", err)
	}
	table := storage.NewTable(schema.Name, schema.Cols, false)
	table.Rows = rows
	for i := range hits {
		hits[i].rowIdx = i
	}
	return table, nil
}
