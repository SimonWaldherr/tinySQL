# Filtered RAG posting retrieval

`FTS_SEARCH_FILTERED`, `RAG_SEARCH` and `HYBRID_SEARCH` share the same
filtered text ranker. For query design and authorization semantics, see
the [RAG guide](rag-guide.md#7-filtering-authorization-and-multi-tenancy).

## Execution contract

Filtered literal-term and literal-OR queries intersect term posting lists with
the sorted authorized row IDs before choosing each term's top-k candidates.
Because OR uses the maximum term score, the union of those per-term winners
contains the exact global top-k. The scorer uses filter-local IDF and average
document length. Global posting bounds remain conservative under that
local normalization.

For a literal term or a list of terms joined by `OR`, the filtered plan
binds its local weights directly. The plan stores one list of term IDs and
weights for the entire disjunction. When the authorized row IDs form a
contiguous range, two binary searches delimit the matching portion of each
posting list. The offsets still refer to the original frequency and block
arrays. For noncontiguous IDs, the scorer walks both lists in order.
When the authorization list has at least 16 times as many entries as a
term's postings, it uses exponential search to skip gaps in that list.

Unauthorized rows never reach the per-term heaps, and context expansion keeps
the same filter. Block pruning rounds outward and uses strict comparisons so ties
retain their previous order.

With fewer than 256 candidates the scorer scans the documents directly.
Phrase, AND, NOT, and expanded wildcard queries retain their existing
evaluators. Unfiltered searches skip the authorization checks.

## Repeated queries

The first request against a shared text index prepares a plan. On reuse,
the plan can keep up to 64 ranked row IDs and scores. The table, version,
columns, query text and resolved filter must all match. A smaller requested
window reads a prefix. A larger window triggers scoring again unless the
previous request found fewer matches than its limit.

The [plan cache budget](rag-serving-performance.md#authorization-filters-and-filtered-fts-plans)
includes the backing array. If the hits would exceed the budget, the plan
keeps its existing prefix. A hit can serve a request even after the document
cache has been evicted. Hybrid search reruns vector scoring and fusion, so
a change of embedding can change the final ranking.

## Preparing a filtered query

`BenchmarkRAGFilteredFTSColdPlan` searches 8,192 documents for
`alpha OR beta OR gamma` and returns 16 rows. The corpus index and filter
are warm. Both query plans are evicted before each iteration. Earlier
versions of this benchmark could reuse cached hits from the small-corpus
search. The comparison below uses the corrected benchmark on both builds.

| Authorized rows | Allocated bytes per query | Allocations per query |
| ---: | ---: | ---: |
| 32 | 14,457 → 13,064 | 114 → 100 |
| 512 | 39,818 → 12,904 | 139 → 99 |

Medians of five alternating runs on an M2 Max with Go 1.27.5.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkRAGFilteredFTSColdPlan$' \
  -benchmem -benchtime=500x -count=5
```

## Verify and measure locally

The differential coverage compares row IDs, order, and scores with the document
scan across dense/sparse/empty filters, block boundaries, gaps, missing terms,
ties, varied `k`, and cancellation. Existing RAG tests cover authorization
isolation, cache invalidation, context expansion, and concurrent queries.
`BenchmarkRAGFilteredPostingSelectivity` and `BenchmarkRAGFilteredPostingGaps`
call the scorer directly to measure intersections even on repeated searches.

```sh
go test ./internal/engine \
  -run 'Test(RAGFilteredPosting|RAGIndexedAllowedIDs|FilteredFTS|RetrievalPreFilterRunsBeforeVectorFTSAndRRF)' \
  -count=1
go test ./internal/engine -run '^$' \
  -bench '^BenchmarkRAG(FilteredPostingSelectivity|FilteredPostingGaps|IndexedAllowedIDs|HybridSearchPreFilterSelective|HybridSearchPreFilterWithExpansion|FTSFilteredBranch)$' \
  -benchmem
go test -race ./internal/engine -run 'Test(RAGFilteredPostingsMatchAuthorizedScan|FilteredFTSPlanConcurrentQueries)' -count=1
```
