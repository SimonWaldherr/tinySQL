# Predicate and string performance

The following paths avoid repeated per-row work without introducing a result
cache:

- `LIKE` and `NOT LIKE`: patterns containing `_` but no `%` or escapes compare
  literal segments directly and decode only wildcard positions. Wildcards still
  consume one Unicode rune, including a decoding error for an invalid byte.
- `IN` and `NOT IN`: a single literal reuses a comparison. Homogeneous lists of
  up to four integer, REAL or text literals use fixed typed arrays. Larger and
  mixed-domain lists use separate exact integer, floating-point and string sets.
  Integer columns can probe floating SQL literals directly.
  Integer-to-integer equality retains all 64 bits; floating comparisons preserve
  the existing conversion semantics. Other values retain raw equality checks.
  Set construction costs time and memory proportional to the list length and is
  outside the lookup measurements below. Bound parameters remain dynamic.
- `BETWEEN` and `NOT BETWEEN`: homogeneous integers and non-NaN floats use direct
  comparisons. NULLs, mixed types, and NaNs retain the general comparison path.
- `LEFT` and `RIGHT`: decode only the requested edge, avoiding a full rune slice.
  Small results from strings larger than 4 KiB are copied when shorter than one
  quarter of the source so they do not retain large backing buffers. Partial
  invalid UTF-8 keeps the former rune-slice normalization behavior.
- `UPPER` and `LOWER`: raw evaluation avoids the function-call scratch pool and
  argument wrappers. Unicode conversion still uses the standard library.

## Text filters

For `SUBSTR(body, -7) = 'timeout'`, the engine walks back seven code points
and compares the suffix directly. A literal `SPLIT_PART` comparison stops
at the requested field. Neither filter needs to store a separate text value
for each row. Prepared statements still read bound arguments on each use.

`LEFT(body, 6) = 'ERROR_'` and `RIGHT(body, 7) = 'timeout'` also compare
the requested slice directly. This applies to equality and inequality with
a fixed width and a text literal on either side. Widths count Unicode code
points. Projecting a short slice from a large string still copies it so the
result can outlive the source row without retaining its entire buffer.

The table gives median times per query from five alternating runs on an
Apple M2 Max, Go 1.27.5, darwin/arm64, with `GOMAXPROCS=2`. The baseline
engine matches `1e6bdcd` (measured before the CI timeout fix was rebased in).
The filters count matches in 50,000 log rows, including NULLs. The padding
queries return 20,000 rows. The last query groups 10,000 ISO timestamps.

| Expression | Before | After | Allocations per query, before → after |
|---|---:|---:|---:|
| `SUBSTR(body, -7) = 'timeout'` | 18.15 ms | 1.51 ms | 49,523 → 19 |
| `SPLIT_PART(body, '_', 1) = 'ERROR'` | 6.31 ms | 0.80 ms | 49,523 → 18 |
| `STARTS_WITH(body, 'ERROR_')` | 4.02 ms | 1.02 ms | 21 → 18 |
| `ENDS_WITH(body, 'timeout')` | 4.09 ms | 1.08 ms | 21 → 18 |
| `CONTAINS(body, 'timeout')` | 11.71 ms | 8.50 ms | 21 → 18 |
| `STARTS_WITH(REPLACE(body, 'ERROR_', 'WARN_'), 'WARN_')` | 8.79 ms | 1.66 ms | 51,023 → 3,022 |
| `LPAD(id, 12, '0')` | 6.47 ms | 4.89 ms | 99,997 → 99,994 |
| `RPAD(grp, 32, '· ')` | 10.06 ms | 4.19 ms | 120,008 → 80,004 |
| `GROUP BY DATE_TRUNC('MONTH', iso)` | 3.50 ms | 0.96 ms | 30,101 → 115 |

In a separate comparison against `63471d7` on the same log fixture, the
median over five 250 ms runs fell from 3.28 to 1.01 ms for LEFT and from
3.07 to 1.18 ms for RIGHT. Both filters went from 49,520 allocations per
query to 18.

Run the relevant benchmarks with the same fixtures and timing windows.
To run the same workloads on `1e6bdcd`, copy `BenchmarkTextCleanup` and
`BenchmarkPadProjection` into that checkout's engine benchmarks.

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' -benchmem -count=5 -benchtime=250ms \
  -bench '^BenchmarkTextSearchAlternatives$/(prefix|suffix)$/^(left|right)$'
GOMAXPROCS=2 go test ./internal/engine -run '^$' -benchmem -count=5 -benchtime=180ms \
  -bench '^(BenchmarkRegexpLikeSubstr|BenchmarkTextSearchAlternatives)$/(prefix|suffix|contains)$/^(substr|starts_with|ends_with|contains)$'
GOMAXPROCS=2 go test ./internal/engine -run '^$' -benchmem -count=5 -benchtime=200ms \
  -bench '^(BenchmarkPadProjection|BenchmarkTextCleanup|BenchmarkDateTimeQueries)$/^(ID|Unicode|Replace|SplitPart|DateTruncGroups)$'
```

## URL lookup, string operations and conversions

`URL_QUERY_GET(url, key)` returns the first valid decoded value. A missing
key yields NULL and a bare key yields an empty string. The lookup skips
malformed fields as Go's `URL.Query` does. For up to 256 ampersands it checks
the configured parameter limit with an equivalent number of empty fields
and then decodes only keys and candidate values. Larger queries use
`URL.Query` directly. Short values from long URLs are copied to avoid
retaining the entire input.

For `URL_RESOLVE('https://example.org/media/', path)`, a compiled projection
parses the literal base once. Parameterized bases and malformed literals
keep runtime evaluation. Relative paths, escapes and fragments follow
Go's `net/url` rules.

`REVERSE` walks UTF-8 code points from the end. Each malformed byte still
produces a replacement character. `CONCAT` and `CONCAT_WS` evaluate each
argument once before sizing the result. They skip NULL and retain empty
strings. Calls with more than eight fields allocate a slice of string headers.

`CAST` and `CONVERT` reuse text values when no formatting or length change
is needed. A byte count within a VARCHAR limit guarantees that the code
point count also fits. CHAR and NCHAR still pad short values. Boolean
conversion preserves the separate rules for CAST, CONVERT and column
assignment. Invalid Boolean text in `TRY_CONVERT` returns NULL without
constructing a discarded error.

### Per-row measurements

Medians from three paired 200 ms runs on Apple M2 Max with Go 1.27.5.
The benchmark evaluates prepared expressions on a single row. Timings
varied with host load. The 81-parameter URL has the requested key first.

| Expression | Time before → after | Allocated bytes before → after |
| --- | ---: | ---: |
| URL_QUERY_GET, 4 parameters | 1,498 → 689 ns | 632 → 168 |
| URL_QUERY_GET, 81 parameters | 20.5 → 3.85 µs | 5,688 → 168 |
| URL_RESOLVE, literal base | 1,727 → 1,142 ns | 536 → 392 |
| REVERSE, 4 KiB ASCII | 45.8 → 17.3 µs | 21,265 → 4,112 |
| REVERSE, mixed UTF-8 | 61.7 → 46.8 µs | 20,496 → 8,208 |
| CONCAT, five arguments | 514 → 319 ns | 192 → 80 |
| CONVERT to VARCHAR(128), short text | 80.7 → 18.0 ns | 16 → 0 |
| TRY_CONVERT to BOOL, invalid text | 64.7 → 17.2 ns | 16 → 0 |

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkURLStringConversion$' -benchmem -benchtime=200ms -count=3
```

## Correctness change

A nonmatching `IN` list containing NULL now produces UNKNOWN, as does its
`NOT IN` counterpart. For example, `2 NOT IN (1, NULL)` produces NULL rather
than TRUE. A matching element still wins: `1 IN (1, NULL)` is TRUE. This applies
to general, raw, and join expression evaluation; WHERE excludes UNKNOWN.

## Measurements

Apple M2 Max, darwin/arm64, Go 1.27.1. Medians of three isolated 300 ms runs,
comparing the parent implementation with this change. These are focused engine
microbenchmarks, not end-to-end query throughput claims.

| Benchmark | Before | After | Speedup |
| --- | ---: | ---: | ---: |
| LEFT, 4 of 30,000 Unicode runes | 220,544 ns | 70.08 ns | 3,147× |
| RIGHT, 4 of 30,000 Unicode runes | 146,833 ns | 82.54 ns | 1,779× |
| IN, integer miss in 1,000 float literals | 2,459 ns | 12.91 ns | 190× |
| NOT IN, same list | 2,460 ns | 12.94 ns | 190× |
| BETWEEN, homogeneous float values | 17.73 ns | 7.272 ns | 2.44× |
| UPPER, raw column expression | 103.1 ns | 95.30 ns | 1.08× |
| LIKE, `document____.json` | 51.92 ns | 18.95 ns | 2.74× |

LEFT/RIGHT allocations fall from 122,912 B / 3 allocations to 32 B /
2 allocations. IN, BETWEEN, and the LIKE matcher allocate nothing per lookup.
UPPER remains at 40 B / 2 allocations when the text changes case.

```sh
go test ./internal/engine -run '^$' \
  -bench 'Benchmark(ShortStringEdges|IntegerInFloatLiterals|BetweenNumeric|RawUpper|LikeFixedWidth)$' \
  -benchmem -count=3 -benchtime=300ms
```

Regression tests cover Unicode and invalid UTF-8, NULL truth tables across
execution paths, large integer precision, NaN, mixed list types, prepared IN
parameters, and SQL-level LIKE/NOT LIKE/IN/NOT IN/BETWEEN behavior.

## Short IN lists and indexed SELECT follow-up

Short-list probes check the row type once. Integer probes retain exact 64-bit
equality; REAL probes keep the existing conversion of integer candidates.
NULL-only lists, empty lists and NOT IN with NULL keep their WHERE-filter
semantics. General expressions still distinguish FALSE from UNKNOWN, and bound
parameters are read on each execution.

Index planning skips IN candidate construction for a column without a secondary
or constraint index. Eligible lists construct temporary equality nodes in one
bounded allocation instead of allocating one node per value. The complete
WHERE residual, physical-row ordering, duplicate removal and 64-choice budget
are unchanged. Existing OR expression nodes are reused directly.

Apple M2 Max, Go 1.27.4, GOMAXPROCS=2, baseline `972f1a6`. Values are medians
of three 100 ms runs over identical fixtures, including final result creation:

| Workload | Before | After | B/op, before → after | Allocations/op, before → after |
|---|---:|---:|---:|---:|
| COUNT, four text IN values, 10,000 rows | 167.32 µs | 128.36 µs | 2,840 → 2,264 | 30 → 23 |
| COUNT, 64 primary-key IN values | 26.86 µs | 25.98 µs | 19,042 → 19,170 | 302 → 239 |
| Vector ORDER BY/LIMIT with two text IN values, 10,000 2D vectors | 211.95 µs | 130.08 µs | 9,184 → 8,929 | 79 → 75 |
| REPL read, 1,024 rows with INT/TEXT/BLOB columns | 543.63 µs | 500.70 µs | 547,850 → 449,451 | 8,997 → 6,951 |

The indexed case reduces allocation count while reserving 128 more bytes per
execution. REPL figures include the driver query and row-map materialization;
they exclude terminal rendering. The vector case measures filtering and ranking
together, with unchanged distance kernels. Larger dimensions and different hit
distributions change the payoff. These local timings are not latency guarantees.

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench 'Benchmark(InFilterSetup|SmallInProbe|InSelectPaths)$' -benchmem -count=3 -benchtime=100ms
GOMAXPROCS=2 go test ./cmd/repl -run '^$' \
  -bench '^BenchmarkREPLReadRows$' -benchmem -count=3 -benchtime=100ms
```

Regression tests compare short filters with raw evaluation across precision
boundaries, NULLs, NaNs and mixed domains. They also check literal ownership,
filtered vector rankings, parameter changes and indexed-versus-scan results.
REPL tests use a driver that overwrites its BLOB buffer on every row and on
close, and fails after partial results to check error-only text and HTML output.

## OR chains of equalities

The WHERE compiler uses one membership probe for literal equalities on a
single column, such as `id = 1 OR id = 2 OR id = 3`. The scan reuses the
typed `IN` probes, including exact integer equality and mixed integer/float
comparison rules. Parameterized equalities and mixed predicates use their
usual evaluators. `NOT` evaluates SQL's three-valued result before filtering.
The `AND` compiler also gathers terms into reusable scratch space when
checking for combined `ROW_TO_TEXT` predicates.

Medians of seven alternating runs on Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=2`, against `bbc1275`. Each OR benchmark counts matches over
50,000 rows without an index.

| Predicate | Before | After | Bytes/op before → after | Allocs/op before → after |
|---|---:|---:|---:|---:|
| Two integer equalities | 435.5 µs | 258.0 µs | 2,144 → 2,248 | 22 → 21 |
| 16 integer equalities | 3.29 ms | 0.55 ms | 3,127 → 4,953 | 52 → 37 |
| 16 text equalities | 3.45 ms | 0.56 ms | 3,135 → 4,345 | 53 → 31 |

Larger lists allocate more bytes per statement to build the lookup sets.
In the `BETWEEN` count benchmarks the compiler allocates three fewer objects
per query for both literal and parameter bounds. The `BETWEEN` and `IN`
control timings moved by less than 1%.

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^Benchmark(WhereEqualityAlternatives|BetweenCountScan)$' \
  -benchmem -count=7 -benchtime=150ms
```

## Whole-row substring search

```sql
SELECT id FROM orders
WHERE CONTAINS_ALL(ROW_TO_TEXT(), 'urgent', 'widget');
```

`ROW_TO_TEXT()` separates column values with spaces. A nonempty term
without a space can only match inside a single column. For up to 64 such
literal terms, the raw WHERE filter tracks which terms still need a match.
It stops after the first hit for `CONTAINS_ANY` or the last required hit for
`CONTAINS_ALL`. It skips numeric formatting when none of the remaining terms
can occur in the printed number.

Phrases can match across columns. A space, an empty term or more than 64
terms keeps the joined-text comparison. Bound parameters are evaluated at
execution time. Percent signs and underscores remain literal characters.

The benchmarks scan 20,000 rows with three text and two numeric values.
The first query returns matching IDs. The other three have no hits, so
their allocation figures include no result rows. Medians of five alternating
runs against `336b73c` on an Apple M2 Max with Go 1.27.5 and two Go workers:

| Search | Time per query | Allocated bytes per query |
| --- | ---: | ---: |
| All of number, lorem, 123 | 7.16 → 4.67 ms | 4,052,674 → 87,532 |
| All of number, lorem, missing | 6.81 → 2.32 ms | 3,966,258 → 1,042 |
| Either of two absent words | 6.86 → 1.96 ms | 3,966,201 → 1,039 |
| Either of two absent phrases | 6.63 → 6.63 ms | 3,966,209 → 3,966,214 |

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkContains(AllRowScan|RowText)$' -benchmem -count=5 -benchtime=150ms
```
