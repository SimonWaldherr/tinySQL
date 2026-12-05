# Four-engine comparison

This benchmark uses the same prepared statements and result checks through
`database/sql` for tinySQL, native SQLite, modernc SQLite and MariaDB. The
separate Go module keeps the native SQLite and MariaDB drivers scoped to the
benchmark. Both SQLite drivers report SQLite 3.54.1 with the same source ID.

## Results

Median microseconds per operation from five alternating samples on an Apple
M2 Max with Go 1.27.4. The before column is the tinySQL result from the prior
matrix at `260f540` with the local sorted-window and REAL-prefix changes applied.

| Workload | Previous tinySQL | tinySQL | SQLite C | SQLite modernc | MariaDB | tinySQL rank |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Primary-key lookup | 1.299 | 1.250 | 1.091 | 1.337 | 19.366 | 2 |
| Indexed range, 32 rows | 23.952 | 10.001 | 17.408 | 16.796 | 52.806 | 1 |
| `COUNT` and `SUM`, 64 groups | 244.898 | 249.613 | 2,807.590 | 6,123.010 | 2,907.093 | 1 |
| Bounded join, 256 rows | 13,307.817 | 72.793 | 100.750 | 56.333 | 983.943 | 2 |
| Binary REAL forecast, 6,000 rows | 1,339.834 | 1,358.682 | 5,771.293 | 9,800.888 | 3,746.246 | 1 |
| Decimal REAL forecast, 6,000 rows | 3,551.150 | 3,666.938 | 5,860.212 | 9,873.074 | 3,760.649 | 1 |
| Insert 100 rows and roll back | 31.563 | 20.490 | 22.822 | 28.930 | 165.039 | 1 |

The ordered join applies the integer primary-key bounds before probing the
right table. Its Go allocation volume fell from 17,287,689 to 26,979 B/op.
The index range stops once it has enough rows for the page when the index
covers the predicates and requested order. Its allocation volume fell from
17,806 to 3,422 B/op. The integer batch builds the rows and their primary-key
index together and publishes both after validation.

## Reproduce the comparison

Run the commands below from this directory. Use a dedicated local MariaDB
instance with the `crossbench` database and a Unix socket. The harness uses
the local `root` account, connection-local temporary InnoDB tables and a
disabled session query cache. The measurement used MariaDB 13.1.2 with a
128 MiB InnoDB buffer pool. tinySQL and both SQLite drivers use memory databases.

```sh
go test -mod=readonly -c -o /tmp/four-engines.test
BENCH_MARIADB_SOCKET=/path/to/mysql.sock bash run.sh /tmp/four-engines.test /tmp/four-engines-samples
python3 summarize.py /tmp/four-engines-samples > /tmp/four-engines-summary.tsv
```

Each sample runs for at least 250 ms per workload with one Go worker and
one database connection. Fixtures and statement preparation are outside the
timer. The benchmark reads and verifies the entire result. The write test
includes the start of the transaction, one multi-row insert and the rollback.
The Go allocation columns measure the benchmark process. The C heap and the
MariaDB server's allocations fall outside that counter.

Run `-test.v -test.run '^TestPlans$'` on the test binary with the same socket
environment to inspect the grouping and join plans.
