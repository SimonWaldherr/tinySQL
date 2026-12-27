# Retrieval performance

This page is the entry point for warm search-path measurements. Read the
[RAG guide](rag-guide.md) for retrieval design, not benchmark tuning. Focused
records keep their own baseline and therefore must not be combined into one
speedup claim:

- [exact RAG postings](rag-postings-performance.md) covers lexical top-k,
  vector kernels, fusion, context expansion, and FTS ingestion;
- [filtered RAG postings](rag-filtered-postings-performance.md) covers strict
  authorization filters;
- [RAG serving](rag-serving-performance.md) covers cache reuse across databases,
  result-map allocations, and exact context identity;
- [geospatial performance](geospatial-performance.md) covers predicate and
  grid-window shortcuts; and
- [driver and engine performance](driver-engine-performance.md) covers shared
  pool, binding, and allocation work.

## Moving viewports

For GIS retrieval, combine `pre_filter.equals` and `pre_filter.spatial.bbox`
in the same request. For example, a search can restrict chunks to one
collection inside the visible map rectangle before ranking.

```json
{"pre_filter":{"equals":{"collection":"public"},"spatial":{"geometry_column":"geom","bbox":[4,4,4.9,4.9]}}}
```

Changing the rectangle can miss the cached row set. When a warm grid
predicts a small candidate set, tinySQL checks the rectangle first and
tests unindexed metadata only on the matching rows. Explicit ID lists,
usable equality indexes, cold grids and dateline crossings keep their
existing selection order. The same logic applies to vector, lexical and
hybrid retrieval.

The benchmark varies the rectangle on a grid of 20,000 points. It measures
row selection alone, excluding grid construction and ranking. With an
unindexed collection filter the median fell from 322.7 to 10.3 µs per
selection and allocated bytes fell from 167,337 to 3,082. These local
Apple M2 Max results cover three runs under varying load.

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkRetrievalViewportMetadata$' -benchmem -count=3 -benchtime=250ms -cpu=1
```

## Search-path changes

- RAG's lexical branch evaluates bound, literal OR queries as a flat list of
  term IDs and BM25 weights. OR still takes the maximum term score. Compound
  queries retain their boolean/phrase semantics, and filtered retrieval rebinds
  the weights to the authorized corpus as before. Document-length normalization
  is computed once per document, and recursive evaluation shares the immutable
  cache by pointer.
- Parallel lexical searches and small vector selections merge worker heaps
  directly. [Wide vector selections](vector-pruning-selection.md#parallel-ordering-for-large-result-sets)
  can sort each worker's results while the other workers are still running.
- Spatial grids record whether rows occur in multiple cells. Point layers can
  concatenate candidate lists without deduplication. Broad polygon queries use
  a bitmap; small windows retain a sparse set. Queries covering the complete
  indexed extent enumerate valid rows directly. The final geometry residual
  checks remain in place, and GEO_SEARCH reuses candidate memory for its matches.

## Local measurements

Apple M2 Max, darwin/arm64, Go 1.27.1, GOMAXPROCS=12. Values below are medians
of three warm runs, comparing against the implementation before these changes
(which already included top-k RRF selection). RAG uses 20,000 chunks with
96-dimensional embeddings; GIS uses 20,000 regularly spaced points or polygons.
These are workload-specific measurements, not a latency guarantee.

| Workload | Before | After | Allocation bytes, before → after |
| --- | ---: | ---: | ---: |
| RAG lexical branch | 2.157 ms | 1.832 ms | 67,752 → 63,288 |
| Full RAG hybrid query | 2.311 ms | 2.418 ms | 62,834 → 54,431 |
| Full GIS query, regional point window | 12.217 ms | 9.646 ms | 10,809,104 → 10,363,456 |
| GIS point candidates, regional | 0.906 ms | 0.056 ms | 445,568 → 141,152 |
| GIS polygon candidates, regional | 2.664 ms | 0.317 ms | 502,912 → 51,840 |
| GIS point candidates, complete extent | 2.430 ms | 0.036 ms | 979,328 → 81,920 |
| GIS polygon candidates, complete extent | 4.409 ms | 0.035 ms | 979,328 → 81,920 |
| GIS polygon candidates, small window | 0.049 ms | 0.052 ms | 13,616 → 13,616 |

The full hybrid benchmark does **not** demonstrate a latency improvement:
its median was about 5% higher despite fewer allocations. The lexical branch
improved about 15%, and the full GIS query improved about 21%. Small polygon
windows keep the existing sparse algorithm. Candidate-only speedups exclude
SQL result materialization, which dominates queries returning many rows.

Reproduce the warm workloads with:

```sh
go test ./internal/engine -run '^$' \
  -bench '^(BenchmarkGeoGridCandidates|BenchmarkGeoSearchWarm|BenchmarkRAGHybridSearch|BenchmarkRAGFTSSearchBranch)$' \
  -benchmem -benchtime=700ms -count=3
```

The GIS and initial baseline measurements used 500ms per run; the final RAG
measurements used 700ms. Compare repeated runs on an otherwise idle machine
before drawing conclusions about smaller differences. Cold index building and
process reopen are outside these measurements.
