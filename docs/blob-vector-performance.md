# BLOB and vector execution

## BLOBs

BLOB_LENGTH, BLOB_HEX, BLOB_SUBSTR, BLOB_CONCAT and BLOB_EQUAL use shared value
kernels in both expression evaluators. Raw queries pass values directly,
avoiding pooled Literal wrappers. Native BLOBs remain `[]byte`; constructors,
substrings and concatenations return independently owned bytes. NULL and empty
BLOBs remain distinct. Existing BLOB_CONCAT NULL-as-empty and BLOB_EQUAL
NULL/NULL equality behavior is retained.

Legacy string inputs keep their existing interpretation: surrounding whitespace
is trimmed, valid even-length HEX is decoded, and other text means UTF-8 bytes.
Read-only source views let LENGTH avoid decoding and SUBSTR copy only the
requested bytes. CONCAT classifies strings before allocating its final buffer,
including malformed HEX-like text. Small HEX results do not retain large
whitespace-padded inputs. Native equality uses bytes.Equal. URL-safe base64
decoding selects its alphabet before allocating the output.

SUBSTR checks integer conversion and negative lengths and clamps before adding
the length to its start. Large lengths cannot wrap into an invalid slice. The
same addition fix applies to VEC_SLICE; its output remains independent of the
input vector.

### Images, audio and other binary files

Bind a Go `[]byte` parameter to a `BLOB` column. The SQL executor accepts up
to 64 MiB per BLOB. For a file listing, select the length and a short byte
range to avoid returning the entire payload to the caller. The start offset
is zero-based. The storage backend may still need to read the complete row.

```sql
CREATE TABLE media (id INT, mime TEXT, content BLOB);
INSERT INTO media VALUES (?, ?, ?);
SELECT id, mime, BLOB_LENGTH(content) AS bytes,
       HEX(BLOB_SUBSTR(content, 0, 16)) AS signature
FROM media;
```

**Compatibility note.** On native BLOBs, `MD5`, `SHA1`, `SHA256`, `SHA512`
and `BASE64` previously operated on a formatted decimal list of bytes.
They now process the bytes themselves. Recompute any stored results derived
from those calls before comparing them with new results. Digests produced
by `HASH` and encodings produced by `BLOB_TO_BASE64` are unaffected.
`BASE64_ENCODE` now accepts native BLOBs as well as strings.

For example, `BASE64(X'00FF')` returns `AP8=` and `SHA256(content)` agrees
with `HASH('sha256', content)`. For text, `BASE64('deadbeef')` encodes eight
characters while `BLOB_TO_BASE64('deadbeef')` decodes four hex bytes first.

HEX and Base64 functions allocate the final string once and encode in
chunks. SQL exports write large BLOB literals in chunks of 16 KiB of input
while preserving the uppercase `X'...'` syntax. This bounds the additional
buffer for a large binary cell. The input result set and any buffering by
the destination are separate.

Median cumulative bytes allocated in three paired 200 ms runs on an Apple
M2 Max, Go 1.27.5, with one Go worker. Each export writes one row to
`io.Discard`. The SHA256 comparison includes the correction described above.

| Operation | Before | After |
| --- | ---: | ---: |
| BLOB_TO_BASE64, 1 MiB | 2,801,704 | 1,400,872 |
| BLOB_HEX, 1 MiB | 4,194,344 | 2,097,192 |
| HEX, 1 MiB | 12,688,302 | 2,097,168 |
| SHA256, 1 MiB | 28,613,720 | 144 |
| SQL export, 1 MiB | 10,589,600 | 41,024 |
| SQL export, 8 MiB | 102,634,912 | 41,024 |

```sh
GOMAXPROCS=1 go test ./internal/engine ./internal/exporter -run '^$' -bench '^Benchmark(SQL)?MediaBlob$' -benchmem -benchtime=200ms -count=3
```

### Text hashing and decoding

`HASH` and the digest functions hash native BLOBs directly. For text, the
engine uses a local buffer for up to 1 KiB and feeds longer inputs into the
same digest in 1 KiB blocks. Splitting a UTF-8 character across two blocks
does not affect the digest because it covers the original bytes.

`UNHEX` accepts an odd number of digits by treating the first digit as the
low nibble of a byte. Both `UNHEX` and `BASE64_DECODE` build the string
result in chunks. Wrapped Base64 can require a temporary buffer for the
remaining input when a line break interrupts a block. `BLOB_FROM_BASE64`
returns owned bytes and reuses the destination when it retries the URL-safe
alphabet.

Local medians from three paired 200 ms runs with Go 1.27.5 on an Apple
M2 Max. The hashing input and the decoded payload each measure 1 MiB.
Base64 inputs use the standard alphabet with no line breaks.

| Operation | Time before → after | Allocated bytes before → after |
| --- | ---: | ---: |
| SHA256 on text | 500 → 441 µs | 1,048,720 → 1,264 |
| SHA512 on text | 788 → 730 µs | 1,048,848 → 1,456 |
| UNHEX | 978 → 916 µs | 2,097,168 → 1,048,592 |
| BASE64_DECODE | 616 → 581 µs | 2,105,360 → 1,056,784 |
| BLOB_FROM_BASE64 | 985 → 546 µs | 1,056,792 → 1,056,792 |

For 64-byte payloads, `UNHEX` and `BASE64_DECODE` saved one allocation
each with little change in runtime. Long text hashes trade one or two
additional small allocations for a bounded working buffer.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' -bench '^BenchmarkHashEncoding$' -benchmem -benchtime=200ms -count=3
```

## Vectors

### Packed embeddings

`VEC_SEARCH`, `VEC_SEARCH_FILTERED`, `RAG_SEARCH` and `HYBRID_SEARCH` accept
a BLOB column and a binary query vector. Bind Go `[]byte` values containing
headerless little-endian float32 coordinates. Existing SQLite embeddings in
this format can be copied byte for byte.

```sql
CREATE TABLE chunks (id INTEGER PRIMARY KEY, body TEXT, embedding BLOB);
INSERT INTO chunks VALUES (?, ?, ?);
SELECT id, _vec_distance
FROM VEC_SEARCH('chunks', 'embedding', ?, 10, 'cosine')
ORDER BY _vec_rank;
```

Binary queries must contain at least one complete coordinate, have a byte
length divisible by four and contain only finite numbers. Vector ranking
skips malformed or dimension-mismatched embeddings. Lexical retrieval can
still match their text. The search cache widens coordinates directly into
its float64 segments. The stored bytes and projected BLOBs remain unchanged.
For scalar operations use an explicit conversion such as
`VEC_DIM(VEC_FROM_BYTES(embedding))`.

A decoded column can exceed the default 256 MiB vector column cache.
For unfiltered cosine and dot product searches on amd64 or arm64 with
NEON, workers group up to 64 BLOBs and widen the coordinates in registers.
On these platforms, L2 ranking subtracts in float64 before squaring to
preserve small differences between neighbors.
These kernels handle widths divisible by 16. The worker borrows each BLOB
only during the scan. A mixed batch resumes ordinary scoring at the first
row of that batch, preserving earlier hits. Other widths and extreme
cosine norms use the single-row scorer. See the [direct scan measurements](sqlite-retrieval.md#direct-scans-and-index-memory)
for one million embeddings.

### Indexed search above the vector cache budget

Dense IVF indexes group candidates from the selected cells in physical
row order. HNSW can score the unvisited neighbors of a node together.
Individual candidates use a single-row scorer with reusable scratch
space. The [memory guide for large vector columns](rag-serving-performance.md#vector-columns-larger-than-the-cache)
describes the temporary buffers, packed IVF assignments and HNSW snapshot
sharing. The ranking metric and probe settings are unchanged.

The [oversized ANN benchmark](../internal/engine/vector_oversized_benchmark_test.go)
uses a 1 MiB column budget with 8,192 packed 96-dimensional embeddings
to exercise this path without building a million-node graph. Each run
rotates 64 cosine queries over a warm index for 2,048 top-ten searches.
The table reports the median and range of three runs on an M2 Max with
Go 1.27.5 and four Go workers available. The baseline uses the scorer
from `f6a64af`. Host load varied during these runs.

| Index | µs/query (range) | Go B/query | Allocations/query |
| --- | ---: | ---: | ---: |
| HNSW baseline | 273.5 (269.9–368.9) | 206,029 | 270 |
| HNSW | 57.9 (46.9–78.8) | 960 | 3 |
| IVF baseline | 1,463.3 (1,170.1–2,063.2) | 852,674 | 1,112 |
| IVF | 367.7 (138.1–385.9) | 960 | 3 |

A later comparison with `e5a79ab` used the same clustered fixture and
two Go workers. Three alternating runs of 8,192 warm HNSW lookups each
took 20.30 µs (19.89–20.56) before and 15.32 µs (15.02–16.02) after
batching neighbor scores and sharing the snapshot. Both builds made two
allocations per query, with median volume rising from 192 to 208 bytes.

These are engine timings for approximate retrieval. They exclude index
construction, SQL result transfer and model inference. See the
[SQLite comparison](sqlite-retrieval.md#million-row-comparison) for
end-to-end SQL queries, including an exact vector scan.

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkVecOversizedPackedANN$' \
  -benchtime=2048x -benchmem -count=3 -cpu=4
go test ./internal/engine -run '^$' -bench '^BenchmarkVecOversizedPackedANN$/^hnsw$' \
  -benchtime=8192x -benchmem -count=3 -cpu=2
```

### Conversion and scoring

Flat numeric JSON arrays are parsed into one sized float64 slice without a
temporary byte copy or repeated slice growth. Other shapes retain encoding/json
validation and the former conversion diagnostics. JSON `null`, empty arrays and
null array elements retain their previous behavior. VEC_TO_JSON still uses
encoding/json.

For short fixed-point JSON numbers, the parser collects the digits while
checking the number syntax. It divides only when both the mantissa and
power of ten are exactly representable in float64. Applying the sign last
preserves negative zero. Exponents and longer tokens use `strconv.ParseFloat`.
This also applies to JSON embeddings supplied to the RAG functions.

VEC_TO_BYTES continues to return lowercase HEX text containing little-endian
float32 values. It writes that text directly. VEC_FROM_BYTES decodes HEX directly
into its float64 result; native binary input also yields an owned vector.
Float32 rounding, signed zero, NaN/Inf and malformed-input errors are covered
by compatibility tests. Native float64 slices are borrowed for reading, and
functions that transform vectors allocate their own results.

Norm, normalization and cosine use the existing SIMD kernels for ordinary
embeddings, with scaled fallback calculations for extreme finite magnitudes.
This avoids overflowed squared norms and rounded subnormal denominators.
Cached search norms use the same rules in flat, IVF and HNSW searches. Scalar
cosine uses one square root and normalization multiplies by its reciprocal;
their ordinary results may differ from the prior arithmetic by a few ULPs.
Nonfinite inputs retain NaN/Inf behavior, and NaN search distances are excluded.
Quantization also handles finite opposite endpoints whose difference overflows.
Centroid accumulation no longer retains an intermediate slice of input vectors.

VEC_SEARCH now reads its metric with either five or six arguments. Previously,
an explicit index argument caused the fifth argument to be ignored and cosine
to be used even when another metric was requested. Parallel top-k merge storage
is bounded by the source row count, so a very large k does not reserve k entries
over a small table. Metric aliases use the same raw kernels as their main names.

## Measurements

Local kernel measurements on Apple M2 Max, Go 1.27.2, darwin/arm64. Fixtures are
outside the timed section. Benchmarks retain the previous implementations as
same-process controls; these are development measurements, not clean-release
or full-query comparisons. Timing varied with concurrent host load.

| Workload | Bytes/op before → after | Allocations/op before → after |
| --- | ---: | ---: |
| Parse JSON vector, 768 dimensions | ~31,394 → 6,144 | 13 → 1 |
| Encode HEX vector, 768 dimensions | ~9,275 → 6,144 | 3 → 1 |
| Decode HEX vector, 768 dimensions | 9,216 → 6,144 | 2 → 1 |
| Centroid, 64 vectors × 64 dimensions | 2,328 → 536 | 3 → 2 |
| BLOB_LENGTH, 32-KiB payload as HEX | 32,776 → 8 | 2 → 1 |
| BLOB_HEX, lowercase HEX for 32-KiB payload | 163,856 → 16 | 4 → 1 |
| BLOB_SUBSTR, 64 bytes from 32-KiB HEX | 32,856 → 88 | 3 → 2 |
| BLOB_CONCAT, two 32-KiB payloads as HEX | 131,096 → 65,560 | 4 → 2 |
| Decode URL-safe base64, 32-KiB payload | 81,944 → 40,984 | 3 → 2 |

Native 32-KiB BLOB equality measured roughly 9.90 → 0.628 µs with no allocations.
JSON parsing at 768 dimensions measured roughly 88 → 65 µs. Stability checks
add about 1–2 ns to small norm/cosine kernels; no general cosine or normalization
speedup is claimed.

HEX-text concatenation trades extra validation for bounded output allocation:
the final measured sample took roughly 58.0 → 72.0 µs while halving allocated
bytes. Native BLOB concatenation kept its allocation profile and measured
roughly 2.65 → 2.66 µs. Malformed HEX-like text is classified before allocation,
so it cannot cause a large output buffer to be discarded and rebuilt.

```sh
go test ./internal/engine ./internal/driver ./internal/engine/search -run 'Test.*(Blob|BLOB|Vec|Vector)' -count=1
go test -race ./internal/engine ./internal/driver ./internal/engine/search -run 'Test.*(Blob|BLOB|Vec|Vector)' -count=1
go test ./internal/engine -run '^$' -bench '^(BenchmarkBlobKernels|BenchmarkRawBlobFunctions|BenchmarkVectorCodecs|BenchmarkVectorCentroidAccumulation)$' -benchmem -benchtime=300ms -count=3
go test ./internal/engine/search -run '^$' -bench '^BenchmarkVectorNumeric$' -benchmem -benchtime=300ms -count=3
go test ./internal/engine -run '^$' -fuzz '^FuzzVectorJSONCompatibility$' -fuzztime=10s -parallel=2
```

## Exact cosine top-k scans

Flat workers visit rows in physical order and skip heap operations for
candidates that cannot improve the cutoff. Equal distances keep the lower
row ID. For adjacent vector segments with cached norms, the cosine scan
reads those segments directly and uses the existing distance calculation.

On one Go worker on an Apple M2 Max, the cached scan of 200,000 64-dimensional
embeddings took a median 3.32 ms across five runs, down from 3.70 ms before
specializing the cosine scan. This measures exact cosine top-k search in
tinySQL during one cached query.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVecSearchFlatScanManySmallEmbeddings$' -benchmem -count=5
```
