# ORDER BY and aggregate allocation improvements

Measured on 2026-09-08 with Go 1.27.1, darwin/arm64, Apple M2 Max,
GOMAXPROCS=12. Baseline: commit `7606eb0`, compiled through a Go source overlay
with the same benchmark tests. Each comparison uses two 300 ms runs in separate
before/after test binaries, with fixture construction outside the timed section. Queries use in-memory tables; these numbers do not
measure file I/O or cold operating-system caches.

## Results

| Workload | Before | After | Allocated bytes before → after | Allocations before → after |
| --- | ---: | ---: | ---: | ---: |
| 20,000 rows, three-column ORDER BY, LIMIT 20 OFFSET 5 | 521–554 µs | 430 µs | 992,490 → 10,730 | 53 → 49 |
| 20,000 materialized rows, two-column ORDER BY, LIMIT 20 | 794–795 µs | 639–640 µs | 642,000 → 1,808 | 20,004 → 4 |
| 20,000 materialized rows, full two-column ORDER BY | 7.44–7.51 ms | 7.36–7.38 ms | 1,606,704 → 1,613,872 | 20,003 → 4 |
| 20,000 rows, two-column GROUP BY with COUNT and AVG | 1.087–1.089 ms | 0.992–0.993 ms | 288,745 → 288,776 | 3,543 → 3,543 |

A cold FTS control benchmark remained at about 10.3–10.4 ms before and after,
with unchanged allocation levels; this patch makes no cold-FTS speedup claim.
Timing varies between runs; allocated-byte and allocation-count reductions were
consistent in the initial and final comparisons.

The raw limited sort uses about 99% fewer allocated bytes and takes about 20%
less time. Full materialized sorting mainly benefits from fewer individual
allocations; total bytes are slightly higher because Go rounds a large backing
allocation differently from many small allocations. The materialized-row
benchmarks measure sorting only, excluding the cost of building those rows.

## Changes

- Multi-column bounded heaps return the discarded candidate's key slice, or the
  evicted root's key slice, for reuse. A retained row's keys are never overwritten.
  Key storage scales with LIMIT + OFFSET, with one additional candidate, instead
  of the number of scanned matches. Large retained sets use bounded allocation
  chunks. All candidate expressions still execute, preserving errors.
- Full sorting of materialized rows and window partitions packs keys into one
  backing allocation with disjoint, capacity-limited slices. Result maps remain
  independently owned. Input ordering and window row-index mappings retain their
  existing behavior.
- Materialized limited sorts no longer allocate an unused full-sort item slice
  alongside their heap, including the single-column path.
- Raw aggregate plans resolve direct column arguments once per execution.
  COUNT(column), SUM, AVG, MIN and MAX then read the stored column directly.
  Expressions and unresolved names retain the evaluator path; NULL handling,
  decimal arithmetic and range errors remain unchanged. Resolved positions live
  on the execution's table-bound plan, not a shared parsed SQL expression.

Raw top-N retains its existing tie behavior. Materialized top-N continues to
match stable full sorting followed by truncation. Regression tests compare
bounded and full results for NULLs, mixed sort directions, expressions,
LIMIT/OFFSET boundaries and retained sets crossing the key-arena chunk boundary.
Existing aggregate and window tests cover the other affected paths.

## Reproduction

### Large single-column result pages

Materialized one-column ORDER BY now uses the same strategy as multi-column
sorting: if LIMIT + OFFSET retains more than roughly 90% of the available
rows, sort once and truncate instead of building a heap and sorting it again.
The result keeps stable ordering for ties and NULLs. Smaller pages keep the
bounded heap. This limited-sort path leaves input rows in their original order.

A sorting-only benchmark with 20,000 rows and 19,950 retained rows measured
the following local medians with Go 1.27.2 on darwin/arm64, `-cpu=1`:

| Input | Before | After |
| --- | ---: | ---: |
| Already sorted | 46.54 ms | 1.37 ms |
| Reversed | 31.77 ms | 2.33 ms |
| Shuffled | 8.21 ms | 6.91 ms |

Both versions allocate four times per operation. The full sort needs about
8 KiB more for this page (about 1%). Repeated measurements under concurrent
CPU load varied substantially, so these figures describe this local workload
and do not establish a general query speedup. The benchmark excludes row-map
construction, SQL planning and storage I/O.

The baseline sorting kernel is from `736b9a2`; the comparison used a Go source
overlay with the same benchmark and other working-tree changes retained.

```sh
go test ./internal/engine -run 'TestSingleOrderLargePagesMatchStableReference|TestMaterializedSingleOrderLargePageSQL' -count=1
go test ./internal/engine -run '^$' -bench '^BenchmarkMaterializedSingleOrderLargePage$' -benchmem -benchtime=300ms -count=3 -cpu=1
```

### Other sort and aggregate workloads

```sh
go test ./internal/engine -run 'Test(Raw)?BoundedOrderKeysMatchFullSort' -count=1
go test ./internal/engine -run '^$' -bench '^(BenchmarkOrderByMultiColumnLimit|BenchmarkMaterializedOrderKeys|BenchmarkGroupByTwoColumns)$' -benchmem -benchtime=300ms -count=2
go test -race ./internal/engine -run 'Test.*(Order|Window|Aggregate|Rank|Lag|Lead)' -count=1
go test ./...
make test-sql-compat GO_TEST_FLAGS=-count=1
```

## GROUP BY and COUNT execution (2026-10-18)

Materialized aggregation now shares the typed group lookup and query-local
state arena used by raw aggregation. It no longer reserves a string-key map
for half the input rows or allocates every accumulator slice separately for
every group. This benefits grouped COUNT, SUM, AVG, MIN and MAX over subquery
and join results. Materialized, scalar raw and batch grouping use a pair of strings
directly for two text grouping columns; other composite values retain the
existing framed encoding.

Direct-column COUNT queries with at least 2,048 candidate rows can also use
the batch kernel. Repeated COUNTs share extraction and validity masks, and an
ungrouped COUNT(column) counts set bits in those masks. Scratch memory scales
with the number of referenced columns and the fixed batch size, rather than
the table size.
COUNT(*) over an unfiltered physical table continues to read the table
cardinality directly. COUNT with an expression and COUNT(DISTINCT) keep their
separate execution paths.

COUNT(DISTINCT) uses exact integer keys while its non-NULL inputs are integers.
If another type occurs, it migrates once to the existing textual equivalence
rules. Mixed integer, REAL, decimal and text values therefore retain their
previous DISTINCT behavior. NULL handling, first-encounter group order,
integer overflow promotion and exact decimal SUM/AVG are unchanged.

The following allocation measurements used Go 1.27.2 on darwin/arm64
(Apple M2 Max). Fixture construction and SQL parsing are excluded. The
materialized cases use 20,000 input rows; DISTINCT uses 50,000 values.
Before values were recorded as the corresponding kernels from `736b9a2` were
replaced. Other working-tree changes were present, so these are development
measurements rather than comparisons of clean releases. The commands below
measure the current tree; the DISTINCT-set and COUNT-kernel benchmarks also
include the former textual or scalar implementation as a control.

| Workload | Bytes before → after | Allocations before → after |
| --- | ---: | ---: |
| Materialized COUNT/SUM, 50 text groups | 471,960 → 39,240 | 595 → 245 |
| Materialized COUNT/SUM, 20,000 text groups | 15,416,649 → 14,880,276 | 200,123 → 61,443 |
| DISTINCT integer set, 1,000 distinct values | 112,088 → 74,456 | 1,013 → 22 |
| DISTINCT integer set, 50,000 distinct values | 3,747,124 → 2,364,984 | 50,266 → 275 |
| Two-text-key lookup, 350 groups / 20,000 rows | 118,208 → 126,056 | 411 → 58 |
| Two-text-key lookup, 20,000 groups / 20,000 rows | 6,833,984 → 7,749,181 | 21,124 → 1,121 |

The text-pair map trades larger inline keys for fewer allocations: bytes can
increase by roughly 7–13% in these isolated lookup workloads. Its result
values and group states still have separate ownership. DISTINCT's integer
optimization reduces both allocated bytes and object count; mixed types pay
one migration rather than changing equality rules.

Timing was sensitive to concurrent system load. Same-process COUNT kernel
comparisons on 131,072 rows measured about 1.56 ms versus 0.75–0.77 ms for
COUNT(column), and 3.28–3.68 ms versus 1.04–1.07 ms for several COUNTs. These
compare the retained scalar implementation with the batch implementation;
they do not establish a general query speedup. Re-measure on the target
workload and machine before choosing latency budgets.

```sh
go test ./internal/engine -run 'TestCompositeGroupLookup|TestAggregateGroups|TestMaterializedGroupStore|TestAggregateCountBatches|TestDistinctCountInteger|TestCountDistinctIntegerSQL' -count=1
go test ./internal/engine -run '^$' -bench '^(BenchmarkMaterializedAggregate|BenchmarkAggregateCompositeLookup|BenchmarkDistinctIntegerSet|BenchmarkDistinctIntegerSQL|BenchmarkAggregateCountBatches|BenchmarkAggregateCountKernel)$' -benchmem -benchtime=300ms -count=3 -cpu=1 -p=1
```


### Dense integer COUNT(DISTINCT)

A whole-table COUNT(DISTINCT) on a direct integer column with at least
2,048 rows can mark one bit per integer in the observed range and count the
set bits. The executor checks runtime values and signed bounds before
allocating the bitmap.
Occupied hash buckets supply a lower bound on cardinality and cap bitmap
storage at eight bytes per observed bucket. NULLs contribute no bits.
The existing distinct-value set handles ranges outside the bitmap budget
and mixed types.

A heap profile of 10,000 shuffled distinct integers attributed 99.4% of
sampled allocation bytes to the distinct-value set. Three interleaved
250 ms samples per variant against `f5bf4b1` measured these medians through
`database/sql` on an Apple M2 Max with Go 1.27.4 and two Go workers.

| Input | tinySQL B/op before → after | tinySQL time before → after | SQLite B/op | SQLite time |
| --- | ---: | ---: | ---: | ---: |
| 10,000 dense integers | 593,877 → 2,664 | 580 → 45 µs | 521 | 4.821 ms |
| 64 repeated integers | 6,586 → 1,352 | 190 → 45 µs | 504 | 1.053 ms |
| 10,000 wide-spaced integers | 593,773 → 593,769 | 560 → 561 µs | 520 | 1.954 ms |
| Two repeated endpoints | 2,129 → 2,129 | 155 → 157 µs | 504 | 593 µs |

The dense case went from 108 to 22 allocations per query. Allocation counts
in the wide and sparse controls held at 108 and 25, respectively.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParityDistinctIntegerCount$/^(Dense|Wide|Sparse|Repeated)$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

## Text-pair grouping in batches (2026-10-21)

The batch aggregation loop now uses the existing text-pair group lookup for
COUNT/SUM/AVG over two text dimensions. It avoids framing both strings for
every input row and copying the encoded key for each new group. Other key
types retain the local encoding buffer. Group states, encounter order and
scalar fallback for decimal inputs are shared with the previous path.

These measurements compare binaries built immediately before and after this
change, with the same other working-tree changes and benchmark fixtures.
Go 1.27.2, darwin/arm64, Apple M2 Max; 20,000 rows, COUNT(*), SUM(v), AVG(v).
Medians of three alternating 250 ms runs, GOMAXPROCS=1 and -cpu=1; fixture
construction and parsing are excluded. Short/long keys have 350 groups;
unique keys have 20,000 groups. Times are indicative local measurements.

| Keys | Time before → after | Bytes before → after | Allocations before → after |
| --- | ---: | ---: | ---: |
| Short text pairs | 990 → 838 µs | 310,370 → 321,074 | 1,842 → 1,492 |
| Long text pairs | 1,160 → 1,050 µs | 361,155 → 321,074 | 1,844 → 1,492 |
| Unique text pairs | 10.37 → 10.01 ms | 17,447,468 → 18,202,715 | 101,205 → 81,205 |
| Integer control | 978 → 893 µs | 307,570 → 307,570 | 1,842 → 1,842 |
| Mixed control | 977 → 978 µs | 309,810 → 309,810 | 1,842 → 1,842 |

Wider inline map keys increase bytes by about 3–4% for short or unique keys;
long keys reduce bytes by about 11%. This is not a universal memory reduction.
The integer control's timing variation also cautions against attributing every
latency difference to the change. Allocation differences are consistent.

Differential tests cover NULL, Unicode, invalid UTF-8, separator characters,
mixed key types, repeated grouping columns, HAVING/ORDER BY/LIMIT/OFFSET, and
decimal fallback before, at and after batch boundaries.

```sh
go test ./internal/engine -run 'TestBatchTextGroupsMatchScalar' -count=1
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkBatchTextGroups$' -benchmem -benchtime=250ms -count=3 -cpu=1
```

## Grouped pages with multiple sort keys

For a small `LIMIT` after `GROUP BY`, the executor now builds its bounded heap
from the projected sort keys for every `ORDER BY` column. It keeps at most
`LIMIT + OFFSET` aggregate states in the heap and builds result row maps only
for the requested page. The comparison uses the same NULL positioning and
encounter-order tie break as the ordinary sort.

`BenchmarkParityAggregatePage` compares results through `database/sql`.
It sorts 10,000 groups by count, sum, and ID, then returns 20 rows after
skipping 100. On the in-memory fixture, tinySQL went from 5,986,050 to
2,550,218 B/op and from 30,844 to 10,902 allocations. SQLite used 1,506 B/op
and 113 Go allocations. The figures are medians of three runs. Timing varied
with host load, including the SQLite control.

```sh
GOMAXPROCS=1 go test ./benchmarks -run '^$' \
  -bench '^BenchmarkParityAggregatePage$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Pages over ordered integer groups

When an unfiltered input is physically ordered by its single integer group
key, the executor can finish each group before starting the next. After a
key-only order check, it keeps the groups in the page heap and reuses the
discarded accumulator for the next group. It still evaluates all rows,
including groups outside the page, so errors remain visible.

The executor checks the endpoints and samples distinct keys before scanning
the whole key column. This gives sparse inputs a cheap fallback. Unsorted or
mixed-representation keys fall back before evaluating aggregate expressions.

On the 10,000-group page above, three alternating 250 ms samples per variant
gave medians of 5.48 to 3.83 ms and 2,550,225 to 125,184 B/op. SQLite used
7.28 ms and 1,506 B/op in the current runs. The baseline uses the aggregate
executor from `9f797d4`. For 10,000 rows with one group, Go allocation
volume stayed at 2,568 B/op. With four widely spaced keys, it rose from
3,792 to 3,816 B/op and time was about 144 µs in both variants.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkOrderedIntegerGroupPageFallback$' -benchmem -benchtime=250ms -count=3
```

Unordered input can use the same page heap when the integer key range is
dense and the aggregates read direct columns. The executor links row
positions in input order and visits each group at its first occurrence.
This keeps per-group addition order and the sort tie break. The prepass
checks the key range and row shapes before allocating the links. Sparse or
mixed keys and aggregate expressions use the ordinary hash path.

On 10,000 shuffled rows with 2,500 groups, three alternating 250 ms samples
gave medians of 740 → 579 µs and 656,117 → 122,579 B/op. SQLite used 5.53 ms
and 1,513 B/op in the current runs. The ordered and low-cardinality controls
had the same allocation counts in both versions.

```sh
GOMAXPROCS=1 go test ./benchmarks -run '^$' \
  -bench '^BenchmarkParityShuffledAggregatePage$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

The group page heap keeps integer and float ranking keys inline with each
reusable aggregate state. This avoids boxing SUM, AVG and COUNT results for
groups that never reach the page. It uses the same mixed-number comparison,
NULL placement and tie break as the full sort. Decimal results use the
general comparator.

Three matched 250 ms samples against `621e703` on an Apple M2 Max with Go
1.27.4 and one Go worker gave these medians for the 10,000-row fixtures.

| Input | tinySQL time | tinySQL B/op | tinySQL allocs/op | SQLite time | SQLite B/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ordered | 3.61 → 2.32 ms | 125,178 → 47,445 | 10,184 → 183 | 6.47 ms | 1,504 |
| Shuffled | 716 → 540 µs | 122,580 → 104,851 | 2,686 → 185 | 5.57 ms | 1,513 |

```sh
GOMAXPROCS=1 go test ./benchmarks -run '^$' \
  -bench '^BenchmarkParity(Shuffled)?AggregatePage$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

The unordered dense path uses 16-bit row links through 65,535 input rows.
Larger inputs use 32-bit links. Three matched 250 ms samples against
`617e42b` on the same host reduced the shuffled fixture from 104,851 to
74,818 B/op, with 185 allocations and a median of about 0.53 ms in both
variants. SQLite used 1,512 B/op and 5.61 ms.

For deep `OFFSET` pages, the executor can keep the smaller suffix of
aggregate states and project only the requested rows. Reversing the
heap order also reverses NULL placement and the encounter-order tie break
so the page matches a complete sort.

On the 10,000-group fixture with `LIMIT 20 OFFSET 9500`, median tinySQL
time fell from 4.32 ms to about 1.7 ms. Allocation volume fell from
6.94 to 2.53 MB per query and allocation count from 30,843 to 905.
SQLite took 10.35 ms and allocated 1,504 B in the matched comparison.
The measurements used three 250 ms samples per variant against
`0936078` on the same host with one Go worker. Shallow ordered and
shuffled pages retained their previous allocation counts and volumes
in the follow-up control.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityDeepAggregatePage$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

The ordered integer executor also handles deep pages before building a state
for every group. It walks the groups in forward input order and recycles the
discarded states while retaining enough groups to return the suffix.

On the same deep fixture, three matched samples against `5f535c3` cut the
median from 1.76 to 0.71 ms, from 2,533,009 to 162,212 B/op, and from 905
to 208 allocations. SQLite used 10.49 ms and 1,504 B/op. The shallow
ordered and shuffled fixtures retained their prior allocation counts
and volumes.

### Exact numeric ordering

Full sorts, bounded pages and window peers share the numeric key order.
The unboxed float heap encodes each value once and compares its unsigned
key during the sort. NaN uses one key, as do the two signed zeros.

On the 20,000-row float fixture, medians of three alternating 250 ms runs
were 348 → 328 µs for `LIMIT 20`, with 46 allocations in both versions.
The unbounded float sort took 3.35 → 3.22 ms. A typed two-key full sort
stayed near 7.0 ms. The runs used Go 1.27.4 and one Go worker on an Apple
M2 Max.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^Benchmark(OrderByWithLimit|OrderBySingleColumnNoLimit|OrderMultiKeyFullSort)$' \
  -benchmem -benchtime=250ms -count=3
```

## Ranked JOIN aggregate pages

The executor can group matching pairs directly from two stored tables.
An ordered result can group by one or more qualified columns from either
input, with or without a positive `LIMIT`. This path requires an unfiltered
inner equi-join, direct aggregate arguments and ordering by projected
values. Other shapes and unsupported key representations fall back to
the generic executor.

When the larger input exceeds 500 rows, the executor indexes the smaller
input and scans the larger one. On equal sizes it scans the SQL right input.
This follows the generic hash join's encounter order for duplicate matches,
floating-point accumulation and tied groups. The executor sorts the groups
and can select a bounded page before projecting the result.

`BenchmarkJoinGroupByOrderedPair` models the playground's sales and
logistics query. Two 5,000-row inputs produce 30 region and carrier groups.
On an Apple M2 Max with Go 1.27.5 and one Go worker, allocations per query
fell from 7.27 MB to 244 KB including parsing and index construction, and
from 7.26 MB to 22 KB when reusing the parsed statement and join index.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkJoinGroupByOrderedPair$' -benchmem -count=3
```

`BenchmarkParityJoinAggregatePage` joins 10,000 fact rows to 64 dimension
rows, groups by dimension label, and verifies the returned counts and sums
for `ORDER BY total DESC, label LIMIT 10 OFFSET 5` through `database/sql`.
The table gives medians of three 250 ms runs on an Apple M2 Max with Go
1.27.4 and one Go worker. The baseline uses the same benchmark fixture with
the engine from `369841f`. Allocation figures measure Go heap allocation
per query.

| Engine | Time per query | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| tinySQL before | 9.084 ms | 10,464,384 | 60,429 |
| tinySQL after | 0.714 ms | 23,947 | 165 |
| SQLite | 3.226 ms | 1,184 | 63 |

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityJoin(AggregatePage)?$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Text groups on the indexed join input

For a ranked `GROUP BY` on a single text column of an indexed input with
up to 256 rows, the versioned join index stores a one-byte group identifier per
row. Each query creates aggregate state only when a row matches. Equal text
values share a state, NULL and empty text remain separate, and the first
match determines the order of tied groups. Larger indexed inputs and other
group value types use the ordinary group lookup.

On the same ranked join fixture, three matched 250 ms samples against
`886a0bb` reduced tinySQL from 23,771 to 16,822 B/op and from 164 to 153
allocs/op. Median time fell from 697 to 510 µs. SQLite used 1,184 B/op and
63 Go allocations at 3.24 ms. Allocation counts were stable in the
unordered join, ordered join page and single-table aggregate controls.

### Columnar output for ranked aggregate JOIN pages

The bounded aggregate sorter can project the selected groups directly into
columns for `database/sql` and `ExecuteColumnar`. Pages that use the full sort
still apply ordering and pagination to row results. Prepared-query tests
cover prefix, suffix, empty and full-sort pages.

On the same ranked join fixture, three matched samples against `d8996da`
reduced Go allocations from 16,822 to 13,990 B/op and from 153 to 137 allocs/op.
Median tinySQL time was 501 µs before and 514 µs after. SQLite used
1,184 B/op and 63 Go allocations at 3.27 ms. The ungrouped join, ordered join
page and single-table aggregate controls retained their allocation counts.

```sh
GOMAXPROCS=1 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParity(JoinAggregatePage|Join|OrderedJoinPage|Aggregate)$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Shared layout for aggregate states

Group keys, MIN/MAX values and SUM/AVG accumulators share slice headers and
layout information within each arena block. A group stores its position in
the block and keeps its own count span. Reusing an ordered group candidate
clears only that group's values. Decimal and DISTINCT state still allocate
on demand per group.

On the same Apple M2 Max with Go 1.27.4 and two Go workers, three matched
250 ms samples against `6cc3ebe` gave these allocation medians. Sharing the
layout adds one metadata allocation per block and reduces its total bytes.

| tinySQL workload | B/op before → after | Allocs/op before → after |
| --- | ---: | ---: |
| Ranked JOIN aggregate page | 13,991 → 11,767 | 137 → 142 |
| Single-table aggregate | 22,617 → 20,393 | 249 → 254 |
| Shallow ordered group page | 47,270 → 42,182 | 182 → 188 |
| Shuffled group page | 74,645 → 69,556 | 184 → 190 |
| Deep ordered group page | 162,043 → 139,770 | 207 → 219 |

Median ranked JOIN time was 502 µs before and 496 µs after. SQLite used
1,184 B/op and 63 Go allocations at 3.14 ms for the same page. The other
tinySQL latency medians varied by at most 3%.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParity(JoinAggregatePage|Aggregate|AggregatePage|ShuffledAggregatePage|DeepAggregatePage)$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Shared counters in aggregate blocks

The arena block also shares the slice header for counts. Each group stores
its count offset within the block. The stored count span covers the first
through last projection that tracks a count, including numeric sample
counts for SUM and AVG. Leading and trailing projections such as group keys
and MIN/MAX need no count slots.

The following medians use the workloads above. Three interleaved 250 ms
runs per binary used `f43938e` for the baseline aggregate code. Allocation
counts per operation were the same in both variants.

| tinySQL workload | B/op before → after | Time before → after |
| --- | ---: | ---: |
| Ranked JOIN aggregate page | 11,766 → 10,215 | 514 → 528 µs |
| Single-table aggregate | 20,395 → 18,842 | 149 → 156 µs |
| Shallow ordered group page | 42,185 → 39,272 | 2.101 → 2.079 ms |
| Shuffled group page | 69,561 → 66,648 | 419 → 410 µs |
| Deep ordered group page | 139,776 → 128,702 | 623 → 638 µs |

SQLite used 1,184 B/op and 63 Go allocations on the ranked JOIN page in
the separate parity run.

### MIN and MAX in aggregate blocks

Each group reserves value slots from its first MIN or MAX projection through
its last. The block stores the span's starting projection index so leading
and trailing group keys and other aggregates use no MIN/MAX slots.

`BenchmarkParityAggregateExtremaPage` groups 10,000 rows into 2,500 text keys
and checks a 20-group page with COUNT, SUM, MIN, and MAX through `database/sql`.
Five interleaved 250 ms samples per variant against `6bd6a4e` reduced Go
allocation volume from 750,911 to 617,900 B/op at 402 allocations per query.
Median time went from 952 to 929 µs. SQLite used 2,730 B/op at 175 Go
allocations and took 5.970 ms in a separate three-sample run. Single-table
aggregate and shuffled-page control medians varied by at most 1.1%. Ranked
JOIN medians varied in both directions across the two rounds.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParity(AggregateExtremaPage|JoinAggregatePage|Aggregate|ShuffledAggregatePage)$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Bounded pages over text groups

For a full scan with one text grouping column and a small ordered prefix,
the executor can link matching row positions using 16-bit integers. It
visits groups at their first encounter and accumulates each chain in source
order. Only the bounded heap and its current candidate keep aggregate state.
NULL and empty text occupy separate chains.

Before allocating links, the executor samples enough distinct keys to show
that groups account for at least one eighth of source rows and outnumber
the requested prefix by at least two to one. The path covers inputs of
2,048–65,535 rows and direct COUNT, SUM, AVG, MIN, and MAX projections.

On the 2,500-group extrema page, three interleaved 250 ms samples per variant
against `40270a1` reduced Go allocation volume from 617,901 to 250,249 B/op
and allocation count from 402 to 186. Median time fell from 954 to 770 µs.
SQLite took 6.109 ms and used 2,731 B/op at 175 Go allocations in a separate
three-sample run.

Five control-only pairs on the 64- and 256-group extrema fixtures measured
508 → 518 µs and 537 → 542 µs, respectively. Their allocation counts were
200 and 201 in both variants. Ranked JOIN latency varied in both directions
across the two rounds.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParityAggregateExtrema(Page|FewGroups|MediumGroups)$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Compact lookup for text group chains

The first compact table stored a 16-bit group position and a 16-bit
fingerprint. A fingerprint match compared the original text in the group's
first row. The table grows before inserting past three-quarters occupancy.

A heap profile of the 2,500-group extrema page attributed about 64% of
sampled allocation bytes to creating and growing the previous string map.
Three interleaved 250 ms samples per variant against `a2b8149` reduced
allocation volume from 250,250 to 102,790 B/op and count from 186 to 173.
Median time was 758 µs before and 752 µs after. SQLite used 2,731 B/op at
175 Go allocations and took 6.002 ms.

With one group per row, the same fixture measured 1,013,381 → 308,895 B/op,
240 → 179 allocations, and 1.320 → 1.199 ms. This exercises slot table growth
by calling `benchmarkParityAggregateExtremaPage(b, parityRows, 100)`.
The 64- and 256-group controls kept their allocation counts, with median
time changes of +1.2% and +2.9%.

### Chain tails in text hash slots

Each text hash slot now holds the last row position and a fingerprint. A
fingerprint match compares text in that row and appends the incoming row to
its chain. The encounter-order list holds only the first row of each group.

A heap profile against `e2f310f` attributed about 23% of sampled allocation
bytes to creating and growing the previous list of first and last positions.
The ranked 2,500-group page went from 102,790 to 82,308 B/op and from 173 to
171 allocations. SQLite took 6.141 ms and used 2,728 B/op at 175 Go
allocations.

Four interleaved 180 ms checks measured a median of 723 → 720 µs for the
2,500-group page and 551 → 545 µs for the 256-group control. With one group
per row, the same fixture measured 308,895 → 247,322 B/op and
1.174 → 1.138 ms.

### Deferred output projections for ranked text groups

When OFFSET skips at least as many groups as LIMIT returns and the order
uses only projected group keys, MIN, or MAX, one reusable state computes
the sort values. The heap retains these values for ranking and output.
The executor accumulates the remaining projections over the selected groups
in source order, preserving each aggregate's input sequence.

A heap profile against `755bf10` attributed about 28% of sampled allocation
bytes to the state arena and ranking entries. Four interleaved 180 ms checks
on the 2,500-group page at OFFSET 100 measured 82,308 → 61,984 B/op,
171 → 149 allocations, and 725 → 541 µs. SQLite used 2,728 B/op at 175 Go
allocations and took 5.989 ms in a separate three-sample run. The same fixture
at OFFSET 0 measured 665 → 666 µs at 58,912 B/op. The 256-group control
measured 550 → 546 µs at 74,852 B/op.

### Direct column arguments in JOIN aggregates

When a JOIN aggregate takes a direct column argument, the plan resolves the
table side and column index once. Each joined pair then supplies the value
from its stored row. More complex arguments still use the joined-row
expression evaluator. Missing or ambiguous direct columns use the generic
executor for name resolution.

Three interleaved 250 ms samples per variant against `f191d91` measured the
10,000-row ranked JOIN aggregate page at 515 µs before binding and 295 µs
after. Go allocations moved from 10,215 to 10,208 B/op, with 142 allocations
per query in both variants. SQLite took 3.223 ms and used 1,185 B/op and 63
Go allocations in the same fixture. The single-table aggregate, shallow
group page, unordered JOIN, and ordered JOIN page controls varied by at most
1.6% in elapsed time and retained their allocation counts.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParity(JoinAggregatePage|Join|OrderedJoinPage|Aggregate|AggregatePage)$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Encounter order for right-side text groups

The ordered list of matched right-side text groups grows on demand through
the first eight groups. On a ninth distinct match, the executor uses the
dimension row count to reserve up to 64 positions. The list continues to
record first-match order for ties.

On the same ranked JOIN fixture, three interleaved 250 ms samples against
`4556a8b` reduced median Go allocation volume from 10,209 to 9,825 B/op
and allocation count from 142 to 140. Median time was 341 µs before and
331 µs after. SQLite used 1,185 B/op and 63 Go allocations at 3.186 ms.
The unordered JOIN, ordered JOIN page, and single-table aggregate controls
varied by at most 2.3% in time and had the same allocation counts.

## Ordered JOIN pages

For an unfiltered two-table inner equi-join with a positive `LIMIT`, the
executor can keep only the best `LIMIT + OFFSET` pairs of stored row
positions. It reads sort keys from the stored rows and creates result maps
for the requested page. The path requires qualified direct projections
with unique output names and orders by those outputs. It shares the ranked
aggregate path's native key and left-probe checks, preserving duplicate
match order, NULL placement and stable ties. Other shapes use the generic
executor.

`BenchmarkParityOrderedJoinPage` verifies 20 rows after an offset of 100
from a 10,000-row fact table joined to 64 dimension rows through
`database/sql`. The table shows medians of three 250 ms samples against
`bcdcf97` on an Apple M2 Max with Go 1.27.4 and one Go worker. Allocated
bytes are Go heap allocations per query.

| Engine | Time per query | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| tinySQL before | 15.102 ms | 13,875,042 | 80,257 |
| tinySQL after | 1.682 ms | 11,660 | 130 |
| SQLite | 4.515 ms | 2,169 | 156 |

```sh
GOMAXPROCS=1 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParity(OrderedJoinPage|Join|JoinAggregatePage)$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Columnar output for ordered JOIN pages

The SQL driver and `ExecuteColumnar` can write the requested page directly
to positional columns. The statement finishes collecting those values before
releasing its storage lock. The ordinary row API and ineligible queries keep
the existing row projection. Prepared query tests cover NULLs, BLOBs and
reading an earlier result after updating the joined table.

On the same ordered join fixture, three matched samples against `47bf522`
reduced Go allocations from 11,661 to 5,868 B/op and from 130 to 94 allocs/op.
Median tinySQL time was 1.76 ms before and 1.71 ms after. SQLite used
2,169 B/op and 156 allocs at 4.54 ms. The unordered join, ranked aggregate
join and single-table aggregate controls retained their allocation counts.

```sh
GOMAXPROCS=1 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParity(OrderedJoinPage|Join|JoinAggregatePage|Aggregate)$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Compact positions in ordered JOIN pages

The ranking heap stores each match as two 32-bit physical row positions.
The left row position followed by the right row position preserves encounter
order for ties, including duplicate matches across a page boundary. An input
that exceeds the position range uses the generic executor.

On the same fixture, three matched samples against `0d8ff52` reduced median
Go allocation volume from 5,867 to 3,820 B/op. Both variants made 94
allocations per query and took about 1.7 ms. SQLite used 2,168 B/op and
156 allocations at 4.66 ms. The unordered join and ranked aggregate join
controls retained their allocation counts.

## Ordered UNION ALL pages

For two unfiltered physical tables with direct column projections, the
executor reads sort keys from stored rows and keeps only the best
`LIMIT + OFFSET` positions. It projects the requested page with the first
term's column names. The compound alias lookup accepts names from either
term and gives earlier names precedence. The shared sort comparator
preserves NULL placement and encounter order for ties. Pages that need
more than half of the inputs, computed projections, and other set operations
use the existing materializer.

`BenchmarkParityUnionAllPage` checks a 20-row page after an offset of 101
through `database/sql`. It reads two 10,000-row inputs with interleaved
scores and no index on the score column. It orders by an alias from the
second input. Before the change, materializing input rows, projecting
both terms, and aligning the second term's aliases accounted for about
90% of allocated Go bytes.

The table gives medians of three 250 ms samples on an Apple M2 Max with
Go 1.27.4 and one Go worker. The two tinySQL builds were interleaved against
`6e62b1e` with the same fixture. Ordered JOIN and single-table aggregate
controls retained their allocation counts and stayed within 0.3% in time.

| Engine | Time per query | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| tinySQL before | 13.180 ms | 13,862,828 | 80,112 |
| tinySQL after | 1.969 ms | 18,240 | 150 |
| SQLite | 7.523 ms | 2,169 | 156 |

```sh
GOMAXPROCS=1 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParityUnionAllPage$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Ordered grouped results in the SQL driver

Simple grouped queries with distinct output names can now return columns
directly through `database/sql`. A full sort computes the projected keys
once and sorts the positions of the groups before building the result.
Pages already ordered by a bounded heap can write their retained groups
directly into columns. Both paths preserve NULL placement and encounter
order for ties. Expression projections and colliding output names still
use the row finalizer.

Five alternating 140 ms samples against `c77e4ae` on an Apple M2 Max with
Go 1.27.4 and one Go worker used the same module versions in both builds.
Both engines use in-memory tables. The driver benchmark checks every
returned group, including its position and aggregate values.

| Workload | tinySQL time before → after | tinySQL B/op before → after | SQLite time | SQLite Go B/op |
| --- | ---: | ---: | ---: | ---: |
| Full ordered result, 10,000 groups | 6.78 → 4.09 ms | 6,592,191 → 3,402,370 | 8.35 ms | 320,520 |
| Ordered page, offset 100 | 2.16 → 2.13 ms | 39,273 → 33,481 | 6.55 ms | 1,163 |
| Shuffled groups, offset 100 | 0.456 → 0.452 ms | 66,644 → 60,851 | 5.59 ms | 1,168 |
| Ordered page, offset 9,500 | 0.714 → 0.728 ms | 128,695 → 122,903 | 10.29 ms | 1,160 |

```sh
GOMAXPROCS=1 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParity(OrderedAggregate|AggregatePage|ShuffledAggregatePage|DeepAggregatePage)$/^(tinySQL|SQLite)$/^mem$' \
  -benchmem -benchtime=140ms -count=5
```

## Integer keys in JOIN and GROUP BY

The raw equi-join checks unfiltered build inputs of at least 128 rows for
native Go `int` keys. If the range spans at most twice the row count, a
slice indexed by the distance from the minimum key holds the bucket heads.
Building chains backwards keeps duplicate matches in input order without
a second array of tail positions. NULLs, mixed types and wider ranges use
the hash index. Both representations are cached until the table changes.

This query needs only the number of orders per location to calculate the
total for each region.

```sql
SELECT l.region, COUNT(*) AS n
FROM locations l JOIN orders r ON l.id = r.location_id
GROUP BY l.region
```

The index stores a count per bucket. After filtering each side independently,
one lookup per qualifying left row accounts for every matching order.
A predicate that still needs both rows, such as `l.opened < r.created`,
requires individual matches. The same applies to grouping by a right
column.

Batched single-table aggregates use the same range check for an unfiltered
scan grouped by one column. For spans over 64 slots, the executor checks
that at least a quarter of the range (rounded down) is populated before
allocating the group pointers. Groups are created in encounter order and
each accumulator receives its inputs in the original sequence.

The table isolates the JOIN and grouping changes against `136cd31`, before
the [aggregate and string changes](standard-query-performance.md#composed-string-functions-and-numeric-aggregates).
Each value is the median of five alternating 250 ms samples per build
using Go 1.27.5 on an Apple M2 Max with `GOMAXPROCS=1`. The build benchmark
recreates the index on every iteration. The prepared count reuses the index
for 1,000 left rows and 50,000 right rows spread over 500 keys. It returns
one group representing 100,000 matches. Bytes are total allocations per
operation, excluding fixture setup.

| In-memory workload | Time before → after | B/op before → after |
| --- | ---: | ---: |
| Build JOIN index, 50,000 unique integers | 2.065 → 0.249 ms | 1,747,584 → 401,536 |
| Prepared JOIN with grouped COUNT(*), repeated keys | 222.8 → 16.0 µs | 424 → 440 |
| JOIN grouped by two text columns, sorted by SUM, including parsing | 657 → 352 µs | 244,062 → 66,596 |
| Same grouped JOIN, prepared | 418 → 306 µs | 22,394 → 22,125 |
| COUNT(*) over 131,072 rows, 16 integer groups | 1.155 → 0.493 ms | 9,361 → 8,240 |
| Columnar SUM and COUNT(*), 20,000 integer groups | 3.790 → 2.172 ms | 4,842,772 → 3,229,388 |
| One text column, 50 groups, COUNT(*) and AVG | 375 → 386 µs | 29,641 → 29,641 |

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' -benchmem -benchtime=250ms -count=5 \
  -bench '^Benchmark(RawJoinLookupBuild|RawJoinLargePrepared|JoinGroupByOrderedPair|AggregateCountBatches|ColumnarGroupBy|GroupBySingleColumnFastPath)$'
```

## PIVOT by category

A [PIVOT](sql-semantics.md#pivot) on a physical table with
a direct, unqualified value column can aggregate stored rows in one pass.
A comparison of an unqualified column against a literal, `IS NULL` or
`IS NOT NULL` runs directly on the source row before grouping. The engine
creates a group before testing the category, so a group with no matching
category still appears. Each output column uses the existing COUNT, SUM,
AVG, MIN or MAX accumulator. Memory for the accumulators grows with the
number of groups times the number of pivot columns.

Unsupported filters, joins, value expressions and other aggregates use the
general evaluator. It partitions each group into buckets and reuses the
bucket storage for the next group. Both paths index lists of text keys or
integer keys. Mixed types use ordinary SQL comparisons with the source
value on the left. Duplicate categories can populate several aliases.

`BenchmarkPivot` sums 16,384 in-memory sales rows. The filtered case
uses `WHERE amount >= 0` to retain every row. The original measurements
below predate filter pushdown and show medians of five alternating 250 ms samples
per build against `441076c` on an Apple M2 Max with Go 1.27.5 and one
Go worker. Parsing and fixture setup are outside the timed loop.

| Groups | Categories | Filter | Time before → after | Bytes/op before → after |
| ---: | ---: | --- | ---: | ---: |
| 16 | 4 | None | 6.124 → 0.402 ms | 6,416,599 → 17,674 |
| 16 | 64 | None | 24.230 → 0.615 ms | 6,703,280 → 285,210 |
| 1,024 | 8 | None | 10.192 → 2.156 ms | 8,428,736 → 2,036,089 |
| 16 | 64 | All rows pass | 24.445 → 6.124 ms | 7,121,107 → 6,803,523 |

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkPivot$' -benchmem -benchtime=250ms -count=5
```

## UNPIVOT

For a plain projection, `UNPIVOT` reads each source row once and can
stop when the requested page is full if no row-dependent predicate remains.
With `INCLUDE NULLS` and no row-dependent predicate, the number
of output rows per source row is fixed, so `OFFSET` can skip whole
source rows. `ExecuteColumnar` writes projected values directly to
column slices. For a plain projection with a supported label-only
predicate, the executor tests each label once and expands only matching
measures. Repeated labels retain their positions. The page offset counts
rows after label selection and NULL exclusion. Supported filters on
values and retained columns run during expansion.
Joins, grouping and sorting use the general executor after expansion.

The benchmark uses 1,024 rows, one ID and either 2 or 16 integer
measures with 25% NULLs. The `UNION ALL` query has one filtered SELECT
per measure. It produces the same set of values in a different order.
Neither query sorts. Times are medians of three 180 ms samples on an
Apple M2 Max with Go 1.27.5 and one Go worker, excluding parsing and setup.

| Measures | Result rows | Execution | Time/op | Bytes/op |
| ---: | ---: | --- | ---: | ---: |
| 2 | 1,536 | UNION ALL | 887 µs | 919,839 |
| 2 | 1,536 | UNPIVOT | 414 µs | 535,491 |
| 2 | 1,536 | UNPIVOT columnar | 62 µs | 99,436 |
| 16 | 12,288 | UNION ALL | 3,875 µs | 7,202,058 |
| 16 | 12,288 | UNPIVOT | 2,021 µs | 4,263,593 |
| 16 | 12,288 | UNPIVOT columnar | 431 µs | 790,381 |
| 16 | 10 | UNPIVOT LIMIT 10 | 5 µs | 7,152 |

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkUnpivot$' -benchmem -benchtime=180ms -count=3
```

### Filtered PIVOT and UNPIVOT

The PIVOT case above retains all 16,384 rows across 16 groups and 64
categories. The UNPIVOT cases select one of 16 measures with
`WHERE metric = 'm1'`, returning 768 rows. The label filter avoids
building 12,288 intermediate row maps. Its benefit depends on how many
measures the filter retains.

| Query | Time before → after | Allocated bytes/op before → after |
| --- | ---: | ---: |
| PIVOT | 5.562 → 0.688 ms | 6,803,514 → 285,241 |
| UNPIVOT, rows | 2.847 → 0.128 ms | 4,577,600 → 271,656 |
| UNPIVOT, columnar | 2.759 → 0.032 ms | 4,618,469 → 59,611 |

Medians of five alternating 200 ms runs on an Apple M2 Max with Go
1.27.5 and one worker. The baseline uses the engine from `7afa930`
with the same benchmark cases added.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkPivot$/^groups16$/^cols64$/^filtered$' -benchmem -benchtime=200ms -count=5
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkUnpivot$/^16$/^Filtered' -benchmem -benchtime=200ms -count=5
```

### Compound filters on large tables

PIVOT and plain UNPIVOT projections can combine column comparisons,
literal IN lists and NULL tests with AND, OR and NOT. The row evaluator
reads only referenced fields from a reusable scratch row. UNPIVOT
applies OFFSET to matches and continues checking value predicates after
LIMIT so that later comparison errors remain visible.

`BenchmarkLargeFilteredReshape` scans 100,000 rows. PIVOT groups 37,500
matches into 100 groups. UNPIVOT tests 200,000 candidates and returns
1,000 values. Median of three alternating 300 ms runs with one Go worker
on an Apple M2 Max, comparing the same working tree before and after the
compound filter changes.

| Query | Time before → after | Allocated bytes/op before → after |
| --- | ---: | ---: |
| PIVOT | 30.49 → 6.05 ms | 35,830,608 → 93,252 |
| UNPIVOT | 53.07 → 10.18 ms | 76,237,444 → 599,880 |

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkLargeFilteredReshape$' -benchmem -benchtime=300ms -count=3
```

## Reading a materialized CTE

For a single CTE source, `SELECT *` can filter, sort and page the
materialized rows before adding CTE and alias qualifiers to the output.
The result keeps sorted column names and the source stays in its original
order for other readers. Dotted names and case collisions use the general
executor. Direct columnar projections skip the intermediate output maps.
`UNPIVOT` can also read plain CTE columns directly.

`BenchmarkCTEProjection` includes the cost of materializing 20,000 rows
with three columns. Both page queries return 20 rows. The comparison
uses the same working tree before and after the CTE changes, including
the new `UNPIVOT` implementation in both builds. Values are medians of
five alternating 250 ms samples per build on an Apple M2 Max with Go
1.27.5 and one Go worker.

| Consumer | Time before → after | Bytes/op before → after |
| --- | ---: | ---: |
| StarPage (descending ID) | 39.843 → 6.517 ms | 39,534,597 → 6,900,584 |
| Star (all rows) | 17.965 → 9.269 ms | 20,653,504 → 13,769,161 |
| Columns | 8.973 → 4.967 ms | 14,752,090 → 7,868,149 |
| SortedColumns | 10.069 → 5.746 ms | 15,235,622 → 8,351,694 |
| UnpivotPage | 8.471 → 3.856 ms | 13,776,782 → 6,892,080 |

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkCTEProjection$' -benchmem -benchtime=250ms -count=5
```

## WHERE and HAVING predicates

For a computed numeric expression such as `id + 1 IN (...)`, the raw
filter can probe a typed index for lists of at least 16 literals. Integer
comparisons retain all 64 bits. Comparisons involving a floating-point
value use a separate index that rounds integers to floating point.
Simple column probes already have a dedicated filter.

A CTE consumer can bind a qualified column in a literal `IN` predicate
directly to the materialized rows. Eligible grouped queries can evaluate
`IN`, `NOT IN`, `BETWEEN` and `NOT BETWEEN` against existing aggregate
slots. For example, the following query checks the stored count once per
group without keeping a list of input rows for each group.

```sql
SELECT grp, COUNT(*) AS n
FROM t
GROUP BY grp
HAVING COUNT(*) BETWEEN 390 AND 410;
```

A missing match in a list containing NULL remains unknown, including
under negation. Lists containing parameters or subqueries bypass the
literal index so each execution reads current values.

The benchmark uses 20,000 rows, 50 groups and parsed statements. WHERE
queries select 20 rows with a list of 20 integers. Both HAVING queries
return all 50 groups. The baseline includes the preceding CTE and DML
changes. Values are medians of five alternating 200 ms samples on an
Apple M2 Max with Go 1.27.5 and one Go worker.

| Predicate | Time before → after | Bytes/op before → after | Allocations/op before → after |
| --- | ---: | ---: | ---: |
| WHERE id IN (control) | 0.291 → 0.273 ms | 7,749 → 7,748 | 43 → 43 |
| WHERE id + 1 IN | 3.034 → 0.543 ms | 167,800 → 7,785 | 20,044 → 44 |
| WHERE q.id IN, including CTE materialization | 14.992 → 5.120 ms | 13,858,462 → 6,976,057 | 80,060 → 40,069 |
| HAVING COUNT(*) IN (300, 400, 500) | 13.823 → 0.357 ms | 14,620,264 → 28,168 | 80,902 → 248 |
| HAVING COUNT(*) BETWEEN 390 AND 410 | 11.894 → 0.357 ms | 14,618,659 → 28,104 | 80,852 → 248 |

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkPredicateMembership$' -benchmem -benchtime=200ms -count=5
```
