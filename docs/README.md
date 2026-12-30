# Documentation map

## Start here

| What you want to do | Start with |
| --- | --- |
| Try GIS, vector retrieval or the SQL playground | [Runnable demos and expected results](../demos/README.md) |
| Run SQL from a terminal or load a script | [CLI guide](cli-guide.md), [command reference](../cmd/tinysql/README.md) |
| Embed tinySQL in an application | [Go and WASM integration](developer-integration.md), [C, Python, Rust, and Swift bindings](language-bindings.md) |
| Commit or roll back several commands together | [Transactions and savepoints](developer-integration.md#transactions-and-savepoints) |
| Choose a backend, configure a DSN, or back up data | [Storage and persistence](storage-guide.md) |
| Look up a SQL function or check dialect behavior | [Function reference](reference/functions.html), [SQL semantics](sql-semantics.md), [feature gaps](sql-feature-gaps.md) |
| Migrate GIS or RAG content from SQLite | [SQLite retrieval migration](sqlite-retrieval.md) |
| Diagnose a slow query | [Query analyzer](query-analyzer.md), [performance notes](#design-and-performance-notes) |

## Build and change tinySQL

- [Dependencies by build profile](dependencies.md) — offline WASM builds, module versions and purposes.
- [Development guide](development-guide.md) — tests, Make targets, documentation
  checks, hooks, and releases.
- [Repository structure](repository-structure.md) — where packages and commands
  live.
- [Architecture](architecture.md) and [architecture diagrams](architecture-diagrams.md)
  — layer ownership, statement flow, transactions, and persistence invariants.
- [Go API stability](api-stability.md) — supported public APIs, SQL behavior,
  and streaming guarantees.

## Use the runtime

- [Specialized tables](specialized-tables.md) — `keyvalue`, `document`, and
  `timeseries` table profiles.
- [Automatic indexes](automatic-indexes.md) — opt-in observation and index
  creation.
- [Cached inserts](cached-inserts.md) — stage rows and apply them in one batch.
- [Delayed inserts](delayed-inserts.md) — durable scheduled INSERT work.
- [Asynchronous runtime](async-runtime.md) — jobs and the transactional event log.
- [Reactive SQL queries](subscribe-sql.md) — `SubscribeSQL`, limits, and delivery
  semantics.
- [Cold point reads](cold-start-reactive.md) — persisted indexes after reopening
  and ordered integer keys in loaded tables.
- [Columnar execution](columnar-execution.md) — aggregate batches and compact
  result sets.
- [Analytical snapshots](analytical-snapshots.md) — column-oriented table exports
  and their limitations.
- [Clusters and load balancing](cluster.md) — primary/replica deployment.
- [TinyGo and embedded targets](tinygo-guide.md) — supported targets and build
  flow.
- [Calendar conversion](calendar-conversion.md) — date-only conversions between
  Gregorian and other supported calendars.

## Search, RAG, and GIS

- [RAG guide](rag-guide.md) — corpus design, ingestion, hybrid retrieval,
  filtering, evaluation, and operations.
- [RAG optimization roadmap](rag-optimization-roadmap.md) — implemented baseline
  and planned retrieval work.
- [Retrieval maintenance](retrieval-maintenance.md) — cost model, bounds and
  adoption guide for continuously re-imported RAG tables: what a write costs the
  next search, how `Sync` behaves, and how to reproduce the measurements.
- [IVF training](ivf-training-performance.md) — e-means research, reproducible
  initialization, exact convergence and retrieval-quality measurements.
- [Exact vector pruning and selection](vector-pruning-selection.md) —
  SuperKMeans-inspired bounds, batched top-k initialization and result ordering.
- [RAG serving](rag-serving-performance.md) — cache identity, authorization,
  context lookup and result allocations.
- [Retrieval performance](retrieval-performance.md) — search-path measurements
  and links to focused RAG/GIS notes.
- [Exact RAG postings](rag-postings-performance.md) and
  [filtered RAG postings](rag-filtered-postings-performance.md) — detailed
  lexical-retrieval measurements and correctness constraints.
- [Geospatial standards](geospatial-standards.md) — interoperable formats, CRS,
  GeoPackage, and map-service profiles.
- [Geospatial performance](geospatial-performance.md) — geometry and spatial-grid
  execution notes.
- [Tile serving and routing](tiles-routing-serving.md) and [OSM routing](osm-routing.md)
  — serving, route graphs, and OSM import.

## Design and performance notes

- [Million-row comparison with SQLite](sqlite-retrieval.md#million-row-comparison)
  — map viewports, spatial indexes, cosine search and phrase retrieval.
- [Loading and replica lifecycle](loading-replication-performance.md) — restore
  ownership, streamed bootstrap, shutdown, allocation and process-memory measurements.
- [SELECT, conversions, and vector ranking](select-conversion-vector-performance.md)
  — bind conversion declarations, preserve BETWEEN semantics and prepare query vectors.
- [Ordered CTE consumers](cte-order-performance.md) — bind sort keys, select
  pages before allocating output maps, and preserve materialization boundaries.
- [DELETE and materialization](delete-cte-materialization-performance.md) —
  research sources, CTE binding, INTO/TEMP construction and measured tradeoffs.
- [JSON and set performance](json-and-set-performance.md) — Go JSON compatibility,
  streaming export, normalization, and set representation.
- [BLOB and vector execution](blob-vector-performance.md) — byte ownership,
  legacy string inputs and shared value kernels.
- [WASM result transfer](wasm-result-performance.md) — bounded Go-to-JavaScript
  result blocks and compatibility of the browser and Node APIs.
- [RAG, vector, and GROUP BY performance](rag-group-performance.md) — context
  expansion, HNSW traversal, integer grouping, and aggregate pagination.
- [Query and index performance](query-index-performance.md) — text ordering,
  UNION chains, keyword parsing, and persistence snapshots.
- [Memory optimization](memory-optimization.md) — resident-memory versus
  allocation-churn tradeoffs.
- [Driver and engine performance](driver-engine-performance.md) — shared
  allocation and execution-path improvements; it links to focused records below.
- [Standard SQL execution](standard-query-performance.md) — bound SELECT, WHERE
  and UPDATE expressions, plus raw ordering without copying sort candidates.
- [Conditional, NULL and text execution](conditional-expression-performance.md)
  — CASE, ISNULL, NULLIF, COALESCE, computed BETWEEN, TRIM and measured tradeoffs.
- [Numeric DISTINCT and general JOINs](distinct-join-performance.md) — float
  deduplication, mixed-type counts and reuse of integer join keys.
- [Query optimizer research](query-optimizer-research.md) — PostgreSQL, DuckDB
  and SQLite techniques assessed against tinySQL, with adaptive large-page sorts.
- [Ordered SELECT performance](ordered-select-performance.md) — unboxed single-column
  keys, encoded multi-column full sorts, and the bounded-page cutover.
- [CTE alignment](cte-performance.md), [CTE and indexed SELECT](cte-select-performance.md),
  [ORDER BY and aggregates](order-aggregate-performance.md), and
  [windows, DISTINCT, and LIMIT](window-distinct-limit-performance.md).
- [Transaction twins](transaction-twin-performance.md) — a transaction's first
  write reuses the row array and index lists of the table the last commit
  replaced instead of copying the table.
- [Transaction snapshots](transaction-snapshot-performance.md) — `BEGIN` shares
  live tables and copies on first write. Includes benchmarks for savepoints
  and commit change detection.
- [INSERT and UPDATE](insert-update-performance.md),
  [index and trigger allocation](index-trigger-performance.md), and
  [trigger, range-index, WAL, and CTE follow-up](trigger-index-wal-cte-performance.md).
- [CPU and storage modes](cpu-storage-mode-performance.md),
  [query generation](query-generation-performance.md), and
  [streaming and live queries](streaming-live-performance.md).
- [Text predicates](predicate-string-performance.md), [LIKE and views](like-view-performance.md),
  and [REGEXP](regexp-performance.md).
- [SQL hot paths](sql-hotpath-performance.md) — parser allocations, large result
  pages, GROUP BY and stream cleanup.
- [Text, ranges and aggregates](text-range-performance.md) — quoted strings,
  trimming, integer BETWEEN and aggregate execution.
- [Date and time execution](datetime-performance.md) — parsing, formatting and
  date arithmetic.
