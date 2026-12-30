package engine

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// A nil table asks the caller to use its regular filtered path. Filtered
// rankings never use the unfiltered query cache, whose keys omit the ACL.
func pagedFilteredVectors(ctx context.Context, env ExecEnv, a vecSearchArgs, opts *ragPreFilterOptions, maxDistance *float64) (*storage.Table, []vecScoredRow, error) {
	if a.indexMode != vecIndexFlat {
		return nil, nil, nil
	}
	b, ok := env.db.Backend().(*storage.PagedIndexBackend)
	if !ok || !b.IsReadOnly() {
		return nil, nil, nil
	}
	tenant := env.tenant
	if tenant == "" {
		tenant = "default"
	}
	if ctx == nil {
		ctx = env.ctx
	}
	schema, found, err := env.db.PagedIndexMetadata(tenant, a.tableName)
	if err != nil || !found {
		return nil, nil, err
	}
	filter, err := pagedVectorFilter(ctx, b, tenant, schema, opts)
	if err != nil {
		return nil, nil, err
	}
	var spatial *pagedSpatialPredicate
	if opts.Spatial != nil {
		p, err := compileRAGSpatialPredicate(schema, opts.Spatial)
		if err != nil {
			return nil, nil, err
		}
		if ctx != nil && ctx.Err() != nil {
			return nil, nil, context.Cause(ctx)
		}
		spatial = &pagedSpatialPredicate{ragSpatialPredicate: p}
		filter.Predicates = append(filter.Predicates, storage.VectorPredicate{Column: p.column, Match: spatial.matchCell})
	}
	sort.SliceStable(filter.Predicates, func(i, j int) bool {
		return filter.Predicates[i].Column < filter.Predicates[j].Column
	})
	if filter.RowIDs != nil && len(filter.RowIDs) == 0 {
		return schema, nil, nil
	}
	col, err := schema.ColIndex(a.colName)
	if err != nil {
		return nil, nil, fmt.Errorf("VEC_SEARCH: %w", err)
	}
	var norm float64
	if a.metric == "cosine" {
		norm = vectorL2Norm(a.queryVec)
	}
	var started time.Time
	if vecAnalyticsEnabled() {
		started = time.Now()
	}
	hits, err := rankPagedVectors(ctx, b, tenant, col, a, norm, filter)
	if err != nil {
		return nil, nil, err
	}
	if spatial != nil && spatial.needsGrid {
		if err := spatial.prepareBounds(ctx, b, tenant, schema, opts.Spatial); err != nil {
			return nil, nil, err
		}
		hits, err = rankPagedVectors(ctx, b, tenant, col, a, norm, filter)
		if err != nil {
			return nil, nil, err
		}
	}
	if !started.IsZero() {
		recordVecQuery(VectorQueryEvent{At: time.Now(), Table: schema.Name, Column: a.colName, Metric: a.metric, Index: vecIndexFlat, K: a.k, Duration: time.Since(started)})
	}
	// Rejected rows can contain large BLOBs. Apply the cutoff after metric
	// finalization and before materializing any complete rows.
	hits = trimVecDistance(hits, maxDistance)
	table, err := readPagedWinners(ctx, b, tenant, schema, hits, a.projection)
	return table, hits, err
}

func pagedVectorFilter(ctx context.Context, b *storage.PagedIndexBackend, tenant string, table *storage.Table, opts *ragPreFilterOptions) (storage.VectorScanFilter, error) {
	var filter storage.VectorScanFilter
	if err := validateRAGPreFilter(opts); err != nil {
		return filter, err
	}
	if opts.AllowedRowIDs != nil {
		column, pos, values, err := ragAllowedIDValues(table, opts)
		if err != nil {
			return filter, err
		}
		if len(values) == 0 {
			filter.RowIDs = []int64{}
		} else {
			filter.RowIDs, err = pagedAllowedIDs(ctx, b, tenant, table, column, pos, values)
			if err != nil {
				return filter, err
			}
			var match func(any) bool
			switch table.Cols[pos].Type {
			case storage.DecimalType, storage.MoneyType:
				match = func(cell any) bool {
					return slices.ContainsFunc(values, func(v any) bool { return ragFilterValuesEqual(cell, v) })
				}
			default:
				match = ragIDMatcher(values)
			}
			// Recheck the ID even when a unique index narrows the scan.
			filter.Predicates = append(filter.Predicates, storage.VectorPredicate{Column: pos, Match: match})
		}
	}
	predicates, err := ragNormalizeEqualityPredicates(table, opts.Equals)
	if err != nil {
		return filter, err
	}
	for _, predicate := range predicates {
		p := storage.VectorPredicate{Column: predicate.pos, Match: func(cell any) bool {
			return ragFilterValuesEqual(cell, predicate.value)
		}}
		if text, ok := predicate.value.(string); ok {
			p.EqualText = &text
		}
		filter.Predicates = append(filter.Predicates, p)
	}
	return filter, nil
}

// Use exact point probes only for a complete key of one known storage
// type. Other columns still use the same matcher in a sequential scan.
func pagedAllowedIDs(ctx context.Context, b *storage.PagedIndexBackend, tenant string, table *storage.Table, column string, pos int, values []any) ([]int64, error) {
	for _, idx := range table.Indexes {
		if idx == nil || !idx.Unique || len(idx.Columns) != 1 || !strings.EqualFold(idx.Columns[0], column) {
			continue
		}
		for _, value := range values {
			if _, text := value.(string); text && dmlTextColumn(table.Cols[pos]) {
				continue
			}
			if !isNumericSQLValue(value) || !numericPagedIndexSeekSafe(table.Cols[pos], value) {
				return nil, nil
			}
		}
		locator, found, err := b.LocateIndex(tenant, table.Name, idx.Name)
		if err != nil || !found {
			return nil, err
		}
		return locator.ResolveUniqueValues(ctx, values)
	}
	return nil, nil
}
