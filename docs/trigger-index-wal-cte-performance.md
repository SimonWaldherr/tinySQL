# Trigger, range-index, WAL, and recursive CTE execution

This note records execution-path changes and their contracts. Measure them with
the current Go benchmark sources on the intended workload; no historical result
files are required to use or verify the features.

## Trigger execution

Trigger runners reuse their `NEW`/`OLD` binding object across rows in one
statement. Calls stay synchronous, nested DML receives its own runner, and row
maps plus `RETURNING` ownership keep their existing behavior. Parsed programs
and trigger caches are unchanged.

## Numeric range indexes

Secondary-index range seeks use bounded scratch for an equality prefix, numeric
bounds, and the combined seek key. Larger prefixes grow normally. Persisted
sorted arrays and mutable skip lists retain validation, table-order sorting, and
independently owned row-ID results. The change affects temporary keys, not index
format or search complexity.

## Advanced WAL checksums

AdvancedWAL writes the same CRC32C byte stream with contiguous header and
reusable scratch for headers, values, and column descriptors. A checksum writer
accepts strings directly. WAL format, locking, transaction ownership, flush
policy, and checkpoint behavior remain unchanged.

AdvancedWAL reuses a 1 KiB buffer for record fields, text fragments and
vector batches. It writes timestamps as decimal Unix nanoseconds. Tests
compare the encoded fields and CRC with the historical checksum stream.

On an Apple M2 Max with Go 1.27.5, five paired 200 ms runs with `-cpu=1`
measured 382 → 217 ns and 1,032 → 0 allocated bytes per event checksum
for an integer ID, a timestamp and 896 bytes of text. The 768-dimensional
vector case took 1.80 → 1.15 µs in a separate run. The checksum scratch
grew from 64 bytes to 1 KiB per WAL. Short scalar and padded BLOB
checksums took 202 → 209 ns and 292 → 308 ns respectively.

```sh
go test ./internal/storage -run '^$' \
  -bench '^BenchmarkAdvancedWAL(EventChecksum|CalculateChecksum(Blob|PaddedBlob|Vector)?)$' \
  -benchmem -cpu=1 -benchtime=200ms -count=5
```

## Recursive CTEs

Recursive CTEs prepare their positional column mapping once per execution and
reuse it across frontiers. A changed output schema rebuilds that mapping. Each
result row remains independently owned with the same aliases, NULL handling,
and fallback lookup; the shared parsed AST gains no mutable execution state.

## Verify and measure locally

Focused tests cover nested triggers, rollback, CTE aliases and limits, range
boundaries/type safety, WAL corruption/recovery, and byte-identical checksums.
Use the direct benchmark sources to compare a change on the target hardware.

```sh
go test ./internal/engine ./internal/storage -run 'Test(Trigger|RangeIndex|RecursiveCTE|WAL)' -count=1
go test ./internal/engine -run '^$' \
  -bench '^(BenchmarkTrigger(Batch|Bounded)Insert|BenchmarkRecursiveCTEChain)$' -benchmem
go test ./internal/storage -run '^$' \
  -bench '^(BenchmarkRangeSeekScratch|BenchmarkAdvancedWAL(CalculateChecksum|CalculateChecksumBlob|LogInsert))$' \
  -benchmem
go test -race ./internal/engine ./internal/storage -run 'Test(Trigger|RangeIndex|RecursiveCTE|WAL)' -count=1
```
