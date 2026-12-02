# Columnar execution and compact results

tinySQL keeps tables and persistent formats row-oriented. This feature adds two
query-local optimizations: typed batches for eligible numeric aggregates and an
opt-in column-oriented result API. It does not add disk projection pushdown,
column segments, compression, or an Arrow API.

## Aggregate batching

Eligible `COUNT` and direct-column `SUM` and `AVG` queries use batches once
their selected access path has at least 2,048 candidates. A batch contains at
most 256 rows.
Filters still run once per candidate before aggregate values are extracted.
Repeated `SUM`, `AVG`, and `COUNT(column)` projections over one column share its
numeric buffer, NULL bitmap, and running state. A type bitmap tells the
executor how to read each 64-bit cell as an exact integer or a REAL.
Repeated `COUNT(*)` shares its counter. In the 131,072-row
`BenchmarkAggregateKernelAblation/multi/typed_batches` fixture with two
numeric inputs, allocated bytes fell from 10,488 to 5,880 per query.

Grouped queries keep existing key semantics and first-seen group order. HAVING,
sorting, LIMIT/OFFSET, decimal promotion, and floating-point accumulation order
retain the ordinary executor's behavior. Each `SUM` or `AVG` accumulator
stores its active integer or REAL total in a single 64-bit word with a type
flag. This reduces the space per accumulator from 24 to 16 bytes on arm64.
For 20,000 groups with both `SUM` and `AVG`, allocated bytes fell from 14.80
to 14.48 MB per query in `BenchmarkAggregateIntegerPairs/20000/Batch`.
`EXPLAIN` identifies a batch aggregate and the possibility of a scalar fallback.

The group arena stores keys and MIN/MAX accumulators in a shared slice.
This saves one slice header per group and reserves MIN/MAX slots when a
projection needs them. With direct column output already enabled, allocated
bytes fell from 24,777 to 22,792 per query in the in-memory
`BenchmarkParityAggregate` fixture and from 6.81 MB to 6.16 MB per query
in the 20,000-group `BenchmarkColumnarGroupBy` fixture.

Small candidate sets, MIN/MAX, DISTINCT aggregates, and
expression arguments keep the scalar implementation. Nonnumeric or exact-decimal
runtime values move the current batch and the remainder of the query to that
path without reevaluating predicates. Scratch space is bounded by referenced
columns; group state and materialized output can still grow with their result.

## Compact result API

```go
result, err := tinysql.ExecSQLColumnar(ctx, db, "default",
    `SELECT id, amount FROM sales WHERE amount > 0`)
if err != nil {
    return err
}
for row := 0; row < result.RowCount; row++ {
    fmt.Println(result.Values[0][row], result.Values[1][row])
}
```

`ExecuteColumnar` accepts a parsed SELECT. `ColumnarResultSet` contains `Cols`,
`Values[column][row]`, and `RowCount`; each cell is `any` and SQL NULL is `nil`.
Simple unordered physical-table scans write directly to column slices. Complex
queries such as joins, sorts, DISTINCT, CTEs, and alias collisions transpose
the ordinary executor's final result. Eligible single-table `GROUP BY` queries
with direct projections and no `ORDER BY` write their final groups into the
column slices after applying `HAVING`, `LIMIT`, and `OFFSET`.
In the 20,000-group `BenchmarkColumnarGroupBy`, this reduced allocated bytes
from 13.69 MB to 6.81 MB per query.

`database/sql` also consumes these grouped results directly from their
columns. In the in-memory `BenchmarkParityAggregate` fixture, tinySQL's
allocated bytes per query fell from 43,193 to 24,776 and allocations fell
from 374 to 250. SQLite used 2,616 Go-allocated bytes in the same fixture.

The column API has the same authorization, locking, panic recovery, and audit
behavior as ordinary execution. It rejects non-SELECT statements. Returned
slices belong to the caller and are not reused. Nested cell values follow the
existing row API's ownership rules. Results remain fully materialized; use
`ExecuteStream` when the entire output should not stay resident.

## Verify and measure locally

The focused tests compare columnar and row results, exercise error/permission
paths and concurrent calls, and check output ownership. Run the benchmark source
against a representative schema and result shape; its output is local evidence,
not a portability guarantee.

```sh
go test ./internal/engine -run '^TestColumnar' -count=1
go test ./internal/engine -run '^$' \
  -bench '^(BenchmarkColumnar|BenchmarkColumnarOutput|BenchmarkColumnarGrowth|BenchmarkAggregateKernelAblation)$' \
  -benchmem
GOMAXPROCS=1 go test -p 1 ./internal/engine -run '^$' \
  -bench '^BenchmarkColumnarGroupBy$' -benchmem -benchtime=500ms -count=3
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityAggregate$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
go test -race ./internal/engine -run '^TestColumnar' -count=1
```
