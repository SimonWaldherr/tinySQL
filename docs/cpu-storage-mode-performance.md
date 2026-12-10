# GOMAXPROCS and storage-mode performance

Measurements: 2026-09-08, Go 1.27.1, Apple M2 Max (12 hardware CPU cores),
darwin/arm64. `-cpu=1,36` exercises both requested scheduler settings. Setting
GOMAXPROCS to 36 on this host tests oversubscription and contention, not scaling
on a machine with 36 physical cores. No worker-count heuristic is tuned to this
host; existing FTS/vector worker limits continue to respect GOMAXPROCS and workload
size, including their serial paths at GOMAXPROCS=1.

## Changes

- Disk table operations borrow fixed 64 KiB buffered readers/writers from
  `sync.Pool`. Decoders own their result values; no table value references a
  returned I/O buffer.
- Gzip writers reuse their compression state, including the encoding step before
  encryption. Failed writes are reset before reuse. Returned writers detach the
  file/encryption-buffer target. These are disposable GC-managed pools, not
  permanently reserved per-worker buffers; reduced allocation volume is not a
  promise of proportionally lower peak RSS.
- Hybrid/Index LRU hits skip list mutation when the table is already most recent.
  The unused private LRU timestamp is removed; CachedTable.LastAccess and exact
  LRU order remain maintained. No sampling or approximate eviction is introduced.

The disk changes also serve Hybrid/Index cache misses and saves, and JSON table
files. They leave encoding formats, flush/error handling, file fsync, atomic rename
and directory fsync intact. Memory, WAL and paged storage do not gain a new codec
or persistence policy from this patch.

## Backend measurements

Backend fixtures have 1,000 rows. Baseline runs use 150 ms; concurrent after-runs
use two 200 ms repetitions. These short samples illustrate allocation and cache
costs; file-write times vary with filesystem sync latency.

| Workload | GOMAXPROCS | Before ns/op | After ns/op |
| --- | ---: | ---: | ---: |
| Concurrent Hybrid cache hits | 1 | 120 | 93.5–94.3 |
| Concurrent Hybrid cache hits | 36 | 317 | 252–257 |
| Concurrent Index cache hits | 1 | 121 | 87.7–91.8 |
| Concurrent Index cache hits | 36 | 362 | 251–256 |
| Concurrent Disk reads | 1 | 793,444 | 758,560–765,004 |
| Concurrent Disk reads | 36 | 137,158 | 118,595–131,298 |

Parallel ns/op is aggregate throughput cost, not one request's latency. The hot
cache benchmarks allocate zero bytes before and after. Contention still makes
these tiny cache operations slower at 36 than at 1; this change reduces that cost
without claiming linear scaling.

For repeated compressed disk saves, allocated bytes/op fall from about 1.44 MB
to 0.294 MB at GOMAXPROCS=1 and 0.385 MB at 36 in the measured runs. Pool misses and
GC affect those totals. Uncompressed reads save roughly one 64 KiB allocation per
operation; concurrent reads at 36 measured about 405 KB/op instead of 465 KB/op.
Durable writes remain around 11–13 ms here: no proportional latency improvement
is claimed from the large allocation reduction.

Disk read benchmarks reopen/decode files, but do not purge the operating system's
page cache. Hybrid/Index reads are warmed by fixture saves. They are not cold-disk
measurements and should not be interpreted as such.

## SQL and reopen matrix

`BenchmarkStorageModeCPU` exercises one parsed, filtered LIMIT query over 128
rows, with warm database/table caches. Both sequential and concurrent readers
validate the returned row count and first ID. This guards mode compatibility;
Disk/JSON may serve already-loaded table leases, so it does not measure physical
file reads on every query.

| Mode | Sequential ns/op, 1 / 36 | Parallel ns/op, 1 / 36 |
| --- | ---: | ---: |
| Memory | 1,672 / 1,493 | 1,661 / 1,463 |
| Disk | 1,598 / 1,528 | 1,727 / 1,445 |
| Hybrid | 1,644 / 1,741 | 1,832 / 1,485 |
| Index | 1,587 / 1,552 | 1,751 / 1,337 |
| JSON | 1,569 / 1,564 | 1,780 / 1,499 |
| Paged Index | 1,966 / 1,913 | 2,133 / 1,836 |

These are after-change measurements, not before/after speedup claims.
`TestStorageModesCPUReopen` checks persisted rows after close/reopen for all six
modes at both scheduler settings. WAL recovery and optional SQLite storage have
separate tests and are not covered by this matrix.

## Reproduction

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkStorageModeCPU$' -benchmem -benchtime=150ms -cpu=1,36
go test ./internal/storage -run '^$' -bench '^BenchmarkConcurrentLoad$' -benchmem -benchtime=200ms -count=2 -cpu=1,36
go test ./internal/storage -run '^$' -bench '^(BenchmarkLoadTable|BenchmarkSaveTable)$/^(Disk|DiskGzip|Hybrid|Index)$/^rows=1000$' -benchmem -benchtime=150ms -cpu=1,36
go test ./internal/engine ./internal/storage ./internal/driver ./driver -cpu=1,36 -count=1
go test -race ./internal/storage -run 'Test.*(BufferPool|LRU|Disk|Hybrid|Encrypt)' -cpu=1,36 -count=1
```

Additional regression coverage checks GOB/JSON result ownership after buffer
reuse, compressed writer recovery after an I/O failure, gzip CRC/trailer integrity,
and concurrent buffer-pool updates and accesses.

The FTS scan equivalence test now checks the serial worker count at
GOMAXPROCS=1 and a bounded parallel worker count above 1, instead of rejecting
the correct single-worker setting. Its comparison with the serial reference is
retained at both settings.

## Snapshot, reopen, and cache admission

Snapshot capture copies row headers for tables without JSON columns. The
encoder can use the captured rows while later statements replace rows in the
live table. JSON columns still go through their on-disk normalization.

WAL and Advanced WAL read the recovery fields together with the tables on
open. The fields describe the same checkpoint image that was restored.
Advanced WAL opened on its own also reads its three recovery fields in one
pass. Both the classic and compact GOB layouts are supported.

Compressed table files, row-block frames, and checkpoints reuse gzip reader
state. The readers still verify the gzip trailer before returning data.
Hybrid, Index, and the Paged Index table cache reject entries larger than the
entire table-cache budget before considering eviction.

Local runs on Apple M2 Max, Go 1.27.5, `GOMAXPROCS=2`. Memory figures are
allocated bytes per operation as reported by Go's benchmarks. WAL fixtures
contain a checkpoint and an empty log. File reads use the OS page cache.

| Workload | Median time before → after | Allocated before → after |
| --- | ---: | ---: |
| Memory snapshot capture, 50,000 rows | 1.40 → 0.40 ms | 2.81 → 1.21 MB |
| Memory snapshot capture and GOB encode, 50,000 rows | 24.28 → 19.23 ms | 19.68 → 18.08 MB |
| Disk gzip table load, 10 rows | — | 90.7 → 49.5 KB |
| Disk gzip table load, 1,000 rows | — | 381.8 → 341.1 KB |
| Gzip row-block decode, 64 KiB payload | — | 185.9 → 144.8 KB |
| Hybrid read of one oversized and four cacheable tables | 11.45 → 6.89 ms | 5.96 → 3.24 MB |
| WAL reopen, 32,768 rows | 45.63 → 19.16 ms | 19.32 → 9.65 MB |
| Advanced WAL reopen, 32,768 rows | 86.09 → 18.94 ms | 38.57 → 9.64 MB |
| Advanced WAL reopen with gzip, 32,768 rows | 92.30 → 25.87 ms | 39.36 → 9.80 MB |

In the Hybrid benchmark, each pass previously decoded all five tables. It now
decodes the oversized table and serves the four smaller tables from the cache.

```sh
GOMAXPROCS=2 go test ./internal/storage -run '^$' -bench '^Benchmark(MemorySnapshot|HybridOversizedRead|OpenWALCheckpoint|DecodeCompressedRowBlockFrame)$' -benchmem -count=3
GOMAXPROCS=2 go test ./internal/storage -run '^$' -bench '^BenchmarkLoadTable$/^DiskGzip$/^rows=(10|1000)$' -benchmem -count=3
```

## WAL replay

Basic WAL replay transfers decoded rows into the table. Append and update
deltas use the stored column types to restore values without building a
temporary table. Advanced WAL reuses one small transaction buffer after
commit or abort and clears its row references before reuse.

Medians over five runs on Apple M2 Max, Go 1.27.5, `GOMAXPROCS=2`.
The benchmarks replay existing logs and exclude log writing and fsync.

| Workload | Median time before → after | Allocated before → after |
| --- | ---: | ---: |
| WAL, 4,096 alternating single-row append and update transactions | 8.31 → 7.15 ms | 11.82 → 4.89 MB |
| Advanced WAL, 8,192 single-row transactions | 11.65 → 11.51 ms | 5.93 → 4.43 MB |

```sh
GOMAXPROCS=2 go test ./internal/storage -run '^$' -bench '^Benchmark(WALReplayRowDeltas|AdvancedWALRecoverAutocommit)$' -benchmem -benchtime=300ms -count=5
```

## Large tables and database snapshots

Compact GOB saves reuse typed column buffers within each table. Compact GOB
loads assemble the final row directory from validated blocks. For decoded
tables with no JSON or vector columns, the loader can adopt the row values
without visiting each cell again.

Table files written with `RowBlockFiles` reuse frame payload storage within
each load or save. Each decoder worker owns its input until the frame is
fully decoded. Paged Index table scans reuse a scratch buffer for overflow
values up to 256 KiB. Larger values get per-record storage. Sorted index
builds reuse one buffer for the encoded row IDs.

Replication snapshots capture scalar rows in groups with a shared allocation
for their cells. The writer emits the existing 256-row wire batches and
releases each group after encoding. Capture of 262,144 rows dropped from
262,161 to 145 allocations and from 7.05 to 5.13 ms. This measurement excludes
encoding and transport.

Local runs on Apple M2 Max, Go 1.27.5, `GOMAXPROCS=2`. The allocation column
reports Go's total allocated bytes per operation. File reads use the OS page
cache and file saves include their normal durability barriers.

| Workload | Median time before → after | Allocated before → after |
| --- | ---: | ---: |
| Compact GOB save, 262,144 rows | 28.11 → 25.98 ms | 17.55 → 7.82 MB |
| Compact GOB load, 262,144 rows | 40.20 → 31.24 ms | 84.02 → 60.81 MB |
| Row-block save, 128 MiB of BLOBs | — | 809.9 → 707.5 MB |
| Row-block load, 128 MiB of BLOBs | — | 425.0 → 356.3 MB |
| Paged Index load, 4,096 × 768-dimensional vectors | 5.58 → 4.28 ms | 52.27 → 25.54 MB |
| Paged Index save, 40,000 rows with one sorted secondary index | 34.63 → 29.62 ms | 4.77 → 4.17 MB |

```sh
GOMAXPROCS=2 go test ./internal/storage -run '^$' -bench '^Benchmark(LargeCompactSnapshot|RowBlockLargeTable)$' -benchmem -benchtime=300ms -count=3
GOMAXPROCS=2 go test ./internal/storage/pager -run '^$' -bench '^BenchmarkPageBackend(LoadLargeVectors|SaveLargeIndexedTable)$' -benchmem -benchtime=250ms -count=4
GOMAXPROCS=2 go test ./internal/storage -run '^$' -bench '^BenchmarkCaptureLargeReplicationSnapshot$' -benchmem -benchtime=250ms -count=5
```
