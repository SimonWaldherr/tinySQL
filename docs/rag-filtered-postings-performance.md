# Filtered RAG posting retrieval

This optimization accelerates the lexical branch of filtered `RAG_SEARCH` and
`HYBRID_SEARCH`. It does not change the public API, persistent format, cache
lifetime, RRF fusion, or vector retrieval. For query design and authorization
semantics, see the [RAG guide](rag-guide.md#7-filtering-authorization-and-multi-tenancy).

## Execution contract

Filtered literal-term and literal-OR queries intersect term posting lists with
the sorted authorized row IDs before choosing each term's top-k candidates.
Because OR uses the maximum term score, the union of those per-term winners
contains the exact global top-k. The scorer uses filter-local IDF and average
document length; global posting bounds remain conservative under that local
normalization.

For a literal term or a list of terms joined by `OR`, the filtered plan
binds its local weights directly. The plan stores one list of term IDs and
weights for the entire disjunction. When the authorized row IDs form a
contiguous range, two binary searches delimit the matching portion of each
posting list. The offsets still refer to the original frequency and block
arrays. A gap in the allowed IDs requires the ordinary intersection.

Unauthorized rows never reach the per-term heaps, and context expansion keeps
the same filter. Block pruning rounds outward and uses strict comparisons so ties
retain their previous order. Large row-ID gaps use binary seeks; adjacent IDs
advance monotonically.

Small authorized sets stay on the previous scan path: below 256 candidates,
intersection overhead is usually not worthwhile. Phrase, AND, NOT, and expanded
wildcard queries retain their existing evaluators. Unfiltered posting retrieval
remains separate, so it does not add an authorization branch to every row.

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

```sh
go test ./internal/engine \
  -run 'Test(RAGFilteredPostingsMatchAuthorizedScan|FilteredFTSPlanMatchesAuthorizedCorpus|FilteredFTSPostingRangeMatchesAuthorizedCorpus|RetrievalPreFilterRunsBeforeVectorFTSAndRRF)' \
  -count=1
go test ./internal/engine -run '^$' \
  -bench '^(BenchmarkRAGFilteredPostingSelectivity|BenchmarkRAGHybridSearchPreFilterSelective|BenchmarkRAGHybridSearchPreFilterWithExpansion|BenchmarkRAGFTSFilteredBranch)$' \
  -benchmem
go test -race ./internal/engine -run 'Test(RAGFilteredPostingsMatchAuthorizedScan|FilteredFTSPlanConcurrentQueries)' -count=1
```
