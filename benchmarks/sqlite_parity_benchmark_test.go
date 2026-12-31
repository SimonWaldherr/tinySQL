package benchmarks

// ═══════════════════════════════════════════════════════════════════════════
// tinySQL vs modernc.org/sqlite, measured the way an application would see it.
//
// The other benchmark files in this package drive tinySQL through its direct
// tinysql.Execute API while driving SQLite through database/sql. That is the
// right shape for measuring the storage backends against each other, but it is
// not the comparison someone asking "can I replace SQLite with tinySQL?" needs:
// it hands tinySQL a head start by skipping the driver, the placeholder
// binding, and the row-scanning path that the SQLite side pays for.
//
// Here both engines go through database/sql with bound parameters, on schemas
// and durability settings chosen to match:
//
//	tinySQL/mem              in-memory, no durability       SQLite/mem             :memory:
//	tinySQL/wal-fsync        WAL, ordinary fsync/commit      SQLite/wal-fsync       synchronous=FULL, fullfsync=OFF
//	tinySQL/wal-fullflush    WAL, strongest OS flush/commit  SQLite/wal-fullflush   synchronous=FULL, fullfsync=ON
//	                                                              SQLite/wal-normal  synchronous=NORMAL (weaker durability)
//
// The two WAL tiers distinguish *when* a commit sync happens from the strength
// of that sync. In particular, Go's File.Sync requests F_FULLFSYNC on macOS,
// while SQLite synchronous=FULL uses ordinary fsync unless fullfsync is also
// enabled. tinySQL's default remains the stronger full-flush policy; users can
// opt into wal_sync=normal for the SQLite synchronous=FULL peer. SQLite's
// synchronous=NORMAL is intentionally retained only as a weaker-throughput
// reference, never as a durability-equivalent comparison.
//
// Automatic checkpoints are pushed beyond the timed workload in every WAL
// tier. Commit latency and checkpoint latency are separate measurements; a
// checkpoint must not be charged to a randomly selected autocommit operation.
//
// Every engine gets MaxOpenConns(1). SQLite needs it for :memory: (each
// connection would otherwise get its own empty database) and it removes pool
// scheduling as a variable for both sides.
//
// Run with:
//
//	scripts/with-sqlite.sh go test -tags=sqlitecompare ./benchmarks/ -run='^$' -bench='Parity' -benchtime=200x
//
// The vector benchmark is separate (BenchmarkParityVectorTopK): SQLite has no
// vector type here, so its baseline is what an application without a vector
// extension has to do — read the vectors out and rank them in Go.
// ═══════════════════════════════════════════════════════════════════════════

import (
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"sort"
	"strconv"
	"testing"

	_ "github.com/SimonWaldherr/tinySQL/driver"
	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
)

// parityEngine is one database under test, plus the dialect details that differ
// between the two.
type parityEngine struct {
	name string
	open func(b *testing.B) *sql.DB
	// createRows is the DDL for the row-workload table. The column types differ
	// by dialect; the column names and semantics do not.
	createRows string
	// indexRows creates the secondary index the range-scan benchmark needs, or
	// is empty when the engine cannot use one.
	indexRows string
	// createBuckets is the DDL for the join benchmark's dimension table.
	createBuckets string
}

func parityEngines() []parityEngine {
	const tinyRows = `CREATE TABLE bench (id INT PRIMARY KEY, name TEXT, score FLOAT, bucket INT)`
	const liteRows = `CREATE TABLE bench (id INTEGER PRIMARY KEY, name TEXT, score REAL, bucket INTEGER)`
	const tinyBuckets = `CREATE TABLE buckets (bucket INT PRIMARY KEY, label TEXT)`
	const liteBuckets = `CREATE TABLE buckets (bucket INTEGER PRIMARY KEY, label TEXT)`
	const bucketIndex = `CREATE INDEX bench_bucket ON bench (bucket)`
	return []parityEngine{
		{
			name:          "tinySQL/mem",
			open:          func(b *testing.B) *sql.DB { return openParity(b, "tinysql", "mem://?tenant=default") },
			createRows:    tinyRows,
			indexRows:     bucketIndex,
			createBuckets: tinyBuckets,
		},
		{
			name:          "SQLite/mem",
			open:          func(b *testing.B) *sql.DB { return openParity(b, "sqlite", ":memory:") },
			createRows:    liteRows,
			indexRows:     bucketIndex,
			createBuckets: liteBuckets,
		},
		{
			name: "tinySQL/wal-fsync",
			open: func(b *testing.B) *sql.DB {
				path := filepath.Join(tmpDir(b), "parity")
				return openParity(b, "tinysql", "file:"+path+"?tenant=default&mode=wal&wal_sync=normal&checkpoint_every=1000000&checkpoint_interval=1h&checkpoint_max_bytes=-1")
			},
			createRows:    tinyRows,
			indexRows:     bucketIndex,
			createBuckets: tinyBuckets,
		},
		{
			name: "tinySQL/wal-fullflush",
			open: func(b *testing.B) *sql.DB {
				path := filepath.Join(tmpDir(b), "parity")
				return openParity(b, "tinysql", "file:"+path+"?tenant=default&mode=wal&wal_sync=full&checkpoint_every=1000000&checkpoint_interval=1h&checkpoint_max_bytes=-1")
			},
			createRows:    tinyRows,
			indexRows:     bucketIndex,
			createBuckets: tinyBuckets,
		},
		{
			name: "SQLite/wal-fsync",
			open: func(b *testing.B) *sql.DB {
				path := filepath.Join(tmpDir(b), "parity.sqlite")
				return openParity(b, "sqlite",
					"file:"+path+"?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=fullfsync(OFF)&_pragma=wal_autocheckpoint(0)&_pragma=busy_timeout(5000)")
			},
			createRows:    liteRows,
			indexRows:     bucketIndex,
			createBuckets: liteBuckets,
		},
		{
			name: "SQLite/wal-fullflush",
			open: func(b *testing.B) *sql.DB {
				path := filepath.Join(tmpDir(b), "parity.sqlite")
				return openParity(b, "sqlite",
					"file:"+path+"?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=fullfsync(ON)&_pragma=checkpoint_fullfsync(ON)&_pragma=wal_autocheckpoint(0)&_pragma=busy_timeout(5000)")
			},
			createRows:    liteRows,
			indexRows:     bucketIndex,
			createBuckets: liteBuckets,
		},
		{
			name: "SQLite/wal-normal",
			open: func(b *testing.B) *sql.DB {
				path := filepath.Join(tmpDir(b), "parity.sqlite")
				return openParity(b, "sqlite",
					"file:"+path+"?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=fullfsync(OFF)&_pragma=wal_autocheckpoint(0)&_pragma=busy_timeout(5000)")
			},
			createRows:    liteRows,
			indexRows:     bucketIndex,
			createBuckets: liteBuckets,
		},
	}
}

func openParity(b *testing.B, driverName, dsn string) *sql.DB {
	b.Helper()
	if driverName == "sqlite" {
		sqlitetest.Require(b)
	}
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		b.Fatalf("open %s %q: %v", driverName, dsn, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.Ping(); err != nil {
		b.Fatalf("ping %s %q: %v", driverName, dsn, err)
	}
	b.Cleanup(func() { _ = db.Close() })
	return db
}

func mustExec(b *testing.B, db *sql.DB, query string, args ...any) {
	b.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		b.Fatalf("exec %q: %v", query, err)
	}
}

// seedRows loads n rows in one transaction. Bulk loading through autocommit
// would make setup dominate the benchmark's wall time on the fsync-per-statement
// configurations.
func seedRows(b *testing.B, db *sql.DB, e parityEngine, n int) {
	b.Helper()
	seedRowsWithValues(b, db, e, n, func(i int) (float64, int) {
		return float64(i) * 1.5, i % 64
	})
}

func seedRowsWithValues(b *testing.B, db *sql.DB, e parityEngine, n int, values func(int) (float64, int)) {
	b.Helper()
	mustExec(b, db, e.createRows)
	tx, err := db.Begin()
	if err != nil {
		b.Fatalf("begin seed: %v", err)
	}
	for i := 0; i < n; i++ {
		score, bucket := values(i)
		if _, err := tx.Exec(`INSERT INTO bench (id, name, score, bucket) VALUES (?, ?, ?, ?)`,
			i, fmt.Sprintf("row_%d", i), score, bucket); err != nil {
			_ = tx.Rollback()
			b.Fatalf("seed insert %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatalf("commit seed: %v", err)
	}
	if e.indexRows != "" {
		mustExec(b, db, e.indexRows)
	}
}

const parityRows = 10_000

// ── Writes ────────────────────────────────────────────────────────────────

// BenchmarkParityInsertAutocommit measures one durable INSERT per operation —
// the shape that shows fsync cost most directly.
func BenchmarkParityInsertAutocommit(b *testing.B) {
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			mustExec(b, db, e.createRows)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := db.Exec(`INSERT INTO bench (id, name, score, bucket) VALUES (?, ?, ?, ?)`,
					i, "row", float64(i), i%64); err != nil {
					b.Fatalf("insert: %v", err)
				}
			}
		})
	}
}

// BenchmarkParityInsertTxBatch reports the cost of one transaction containing
// parityBatch inserts, so ns/op is per batch, not per row.
func BenchmarkParityInsertTxBatch(b *testing.B) {
	const parityBatch = 100
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			mustExec(b, db, e.createRows)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := db.Begin()
				if err != nil {
					b.Fatalf("begin: %v", err)
				}
				for j := 0; j < parityBatch; j++ {
					id := i*parityBatch + j
					if _, err := tx.Exec(`INSERT INTO bench (id, name, score, bucket) VALUES (?, ?, ?, ?)`,
						id, "row", float64(id), id%64); err != nil {
						_ = tx.Rollback()
						b.Fatalf("insert: %v", err)
					}
				}
				if err := tx.Commit(); err != nil {
					b.Fatalf("commit: %v", err)
				}
			}
		})
	}
}

func BenchmarkParityUpdateByPK(b *testing.B) {
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			seedRows(b, db, e, parityRows)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := db.Exec(`UPDATE bench SET score = ? WHERE id = ?`,
					float64(i), i%parityRows); err != nil {
					b.Fatalf("update: %v", err)
				}
			}
		})
	}
}

// ── Reads ─────────────────────────────────────────────────────────────────

func BenchmarkParityPointLookupPK(b *testing.B) {
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			seedRows(b, db, e, parityRows)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var name string
				var score float64
				if err := db.QueryRow(`SELECT name, score FROM bench WHERE id = ?`,
					i%parityRows).Scan(&name, &score); err != nil {
					b.Fatalf("point lookup: %v", err)
				}
			}
		})
	}
}

// BenchmarkParityKeyValueLookup measures prepared text-key lookups of small
// BLOBs through database/sql. The mixed trace has a miss every eighth request.
func BenchmarkParityKeyValueLookup(b *testing.B) {
	const rowCount = 4096
	const payloadSize = 256
	keys := make([]string, rowCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%06d", i)
	}
	for _, e := range []struct{ name, driver, dsn, ddl string }{
		{"tinySQL", "tinysql", "mem://?tenant=default", "CREATE VIRTUAL TABLE kv USING keyvalue"},
		{"SQLite", "sqlite", ":memory:", "CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID"},
	} {
		b.Run(e.name, func(b *testing.B) {
			db := openParity(b, e.driver, e.dsn)
			mustExec(b, db, e.ddl)
			tx, err := db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			defer tx.Rollback()
			payload := make([]byte, payloadSize)
			for i, key := range keys {
				binary.LittleEndian.PutUint64(payload, uint64(i))
				if _, err := tx.Exec(`INSERT INTO kv (key, value) VALUES (?, ?)`, key, payload); err != nil {
					b.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
			stmt, err := db.Prepare(`SELECT value FROM kv WHERE key = ?`)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Close()
			for _, workload := range []struct {
				name  string
				mixed bool
			}{{"hit", false}, {"mixed", true}} {
				b.Run(workload.name, func(b *testing.B) {
					b.ReportAllocs()
					i := 0
					var got []byte
					for b.Loop() {
						id := (i * 73) % len(keys)
						miss := workload.mixed && i%8 == 7
						i++
						key := keys[id]
						if miss {
							key = "absent"
						}
						err := stmt.QueryRow(key).Scan(&got)
						if miss {
							if err != sql.ErrNoRows {
								b.Fatalf("lookup absent key: %v", err)
							}
							continue
						}
						if err != nil || len(got) != payloadSize || binary.LittleEndian.Uint64(got) != uint64(id) {
							b.Fatalf("lookup %q: got %d bytes, err %v", key, len(got), err)
						}
					}
				})
			}
		})
	}
}

// BenchmarkParityKeyValueInsert measures append-only prepared writes of
// independent 256-byte BLOBs.
func BenchmarkParityKeyValueInsert(b *testing.B) {
	for _, e := range []struct{ name, driver, dsn, ddl string }{
		{"tinySQL", "tinysql", "mem://?tenant=default", "CREATE VIRTUAL TABLE kv USING keyvalue"},
		{"SQLite", "sqlite", ":memory:", "CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID"},
	} {
		b.Run(e.name, func(b *testing.B) {
			db := openParity(b, e.driver, e.dsn)
			mustExec(b, db, e.ddl)
			insert, err := db.Prepare(`INSERT INTO kv (key, value) VALUES (?, ?)`)
			if err != nil {
				b.Fatal(err)
			}
			defer insert.Close()
			payload := make([]byte, 256)
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				i++
				binary.LittleEndian.PutUint64(payload, uint64(i))
				if _, err := insert.Exec(strconv.Itoa(i), payload); err != nil {
					b.Fatal(err)
				}
			}
			for _, row := range []int{1, i} {
				var got []byte
				key := strconv.Itoa(row)
				if err := db.QueryRow(`SELECT value FROM kv WHERE key = ?`, key).Scan(&got); err != nil || len(got) != len(payload) || binary.LittleEndian.Uint64(got) != uint64(row) {
					b.Fatalf("read insert for %q: got %d bytes, err %v", key, len(got), err)
				}
			}
		})
	}
}

// BenchmarkParityKeyValueUpsert measures prepared replacements of 256-byte
// BLOBs at existing text keys. The working set stays fixed during timing.
func BenchmarkParityKeyValueUpsert(b *testing.B) {
	const rowCount = 4096
	keys := make([]string, rowCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%06d", i)
	}
	for _, e := range []struct{ name, driver, dsn, ddl string }{
		{"tinySQL", "tinysql", "mem://?tenant=default", "CREATE VIRTUAL TABLE kv USING keyvalue"},
		{"SQLite", "sqlite", ":memory:", "CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID"},
	} {
		b.Run(e.name, func(b *testing.B) {
			db := openParity(b, e.driver, e.dsn)
			mustExec(b, db, e.ddl)
			tx, err := db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			defer tx.Rollback()
			seed, err := tx.Prepare(`INSERT INTO kv (key, value) VALUES (?, ?)`)
			if err != nil {
				b.Fatal(err)
			}
			defer seed.Close()
			payload := make([]byte, 256)
			for _, key := range keys {
				if _, err := seed.Exec(key, payload); err != nil {
					b.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
			upsert, err := db.Prepare(`INSERT INTO kv (key, value) VALUES (?, ?)
				ON CONFLICT (key) DO UPDATE SET value = excluded.value`)
			if err != nil {
				b.Fatal(err)
			}
			defer upsert.Close()
			if _, err := upsert.Exec(keys[rowCount-1], payload); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				key := keys[(i*73)%rowCount]
				i++
				binary.LittleEndian.PutUint64(payload, uint64(i))
				if _, err := upsert.Exec(key, payload); err != nil {
					b.Fatal(err)
				}
			}
			var got []byte
			key := keys[((i-1)*73)%rowCount]
			if err := db.QueryRow(`SELECT value FROM kv WHERE key = ?`, key).Scan(&got); err != nil || len(got) != len(payload) || binary.LittleEndian.Uint64(got) != uint64(i) {
				b.Fatalf("read last upsert for %q: got %d bytes, err %v", key, len(got), err)
			}
		})
	}
}

// BenchmarkAdvancedWALPreparedKeyValueUpsert measures prepared replacements
// of a 256-byte BLOB in committed batches of 64 using the AdvancedWAL.
func BenchmarkAdvancedWALPreparedKeyValueUpsert(b *testing.B) {
	dsn := "file:" + filepath.Join(b.TempDir(), "kv") +
		"?tenant=default&mode=advancedwal&wal_sync=normal&checkpoint_every=1000000&checkpoint_interval=1h&checkpoint_max_bytes=-1"
	db := openParity(b, "tinysql", dsn)
	benchmarkPreparedKeyValueUpsertBatch(b, db, "CREATE VIRTUAL TABLE kv USING keyvalue")
}

func BenchmarkSQLiteWALPreparedKeyValueUpsert(b *testing.B) {
	dsn := "file:" + filepath.Join(b.TempDir(), "kv.sqlite") +
		"?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=fullfsync(OFF)&_pragma=wal_autocheckpoint(0)"
	db := openParity(b, "sqlite", dsn)
	benchmarkPreparedKeyValueUpsertBatch(b, db, "CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID")
}

// Measure the first committed replacement in a fresh connection after opening
// a 20,000-key store. Opening, preparing, verification and close are untimed.
func BenchmarkParityColdKeyValueUpsert(b *testing.B) {
	for _, engine := range []struct{ name, driver, ddl, options string }{
		{"tinySQL", "tinysql", "CREATE VIRTUAL TABLE kv USING keyvalue",
			"?tenant=default&mode=advancedwal&wal_sync=normal&checkpoint_every=1000000&checkpoint_interval=1h&checkpoint_max_bytes=-1"},
		{"SQLite", "sqlite", "CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID",
			"?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=fullfsync(OFF)&_pragma=wal_autocheckpoint(0)"},
	} {
		b.Run(engine.name, func(b *testing.B) {
			const rows = 20_000
			const key = "k00010000"
			dsn := "file:" + filepath.Join(b.TempDir(), "kv") + engine.options
			db := openParity(b, engine.driver, dsn)
			mustExec(b, db, engine.ddl)
			tx, err := db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			seed, err := tx.Prepare("INSERT INTO kv VALUES (?, ?)")
			if err != nil {
				b.Fatal(err)
			}
			var payload [32]byte
			for i := range rows {
				if _, err := seed.Exec(fmt.Sprintf("k%08d", i), payload[:]); err != nil {
					b.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
			if err := db.Close(); err != nil {
				b.Fatal(err)
			}

			const upsertSQL = `INSERT INTO kv VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value`
			var version uint64
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				db, err := sql.Open(engine.driver, dsn)
				if err != nil {
					b.Fatal(err)
				}
				db.SetMaxOpenConns(1)
				upsert, err := db.Prepare(upsertSQL)
				if err != nil {
					b.Fatal(err)
				}
				version++
				binary.LittleEndian.PutUint64(payload[:], version)
				b.StartTimer()
				tx, err := db.Begin()
				if err != nil {
					b.Fatal(err)
				}
				if _, err := tx.Stmt(upsert).Exec(key, payload[:]); err != nil {
					_ = tx.Rollback()
					b.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				var got []byte
				if err := db.QueryRow(`SELECT value FROM kv WHERE key = ?`, key).Scan(&got); err != nil || len(got) != len(payload) || binary.LittleEndian.Uint64(got) != version {
					b.Fatalf("committed value version %d: %x, err=%v", version, got, err)
				}
				if err := upsert.Close(); err != nil {
					b.Fatal(err)
				}
				if err := db.Close(); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}

func benchmarkPreparedKeyValueUpsertBatch(b *testing.B, db *sql.DB, create string) {
	b.Helper()
	const batchSize = 64
	mustExec(b, db, create)
	mustExec(b, db, "INSERT INTO kv VALUES ('key', X'00')")
	upsert, err := db.Prepare(`INSERT INTO kv VALUES (?, ?)
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`)
	if err != nil {
		b.Fatal(err)
	}
	defer upsert.Close()

	payload := make([]byte, 256)
	var writes uint64
	b.ReportAllocs()
	for b.Loop() {
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		stmt := tx.Stmt(upsert)
		for range batchSize {
			writes++
			binary.LittleEndian.PutUint64(payload, writes)
			if _, err := stmt.Exec("key", payload); err != nil {
				_ = tx.Rollback()
				b.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
	var got []byte
	if err := db.QueryRow(`SELECT value FROM kv WHERE key = 'key'`).Scan(&got); err != nil || len(got) != len(payload) || binary.LittleEndian.Uint64(got) != writes {
		b.Fatalf("last committed BLOB has %d bytes, err %v", len(got), err)
	}
}

func BenchmarkParityRangeScan(b *testing.B) {
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			seedRows(b, db, e, parityRows)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := db.Query(`SELECT id, name FROM bench WHERE bucket = ?`, i%64)
				if err != nil {
					b.Fatalf("range scan: %v", err)
				}
				n := 0
				for rows.Next() {
					var id int64
					var name string
					if err := rows.Scan(&id, &name); err != nil {
						_ = rows.Close()
						b.Fatalf("scan: %v", err)
					}
					n++
				}
				if err := rows.Err(); err != nil {
					b.Fatalf("rows: %v", err)
				}
				_ = rows.Close()
				if n == 0 {
					b.Fatal("range scan returned no rows")
				}
			}
		})
	}
}

func BenchmarkParityAggregate(b *testing.B) {
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			seedRows(b, db, e, parityRows)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := db.Query(`SELECT bucket, COUNT(*) AS n, SUM(score) AS total FROM bench GROUP BY bucket`)
				if err != nil {
					b.Fatalf("aggregate: %v", err)
				}
				groups := 0
				for rows.Next() {
					var bucket, n int64
					var total float64
					if err := rows.Scan(&bucket, &n, &total); err != nil {
						_ = rows.Close()
						b.Fatalf("scan: %v", err)
					}
					groups++
				}
				_ = rows.Close()
				if groups != 64 {
					b.Fatalf("aggregate returned %d groups, want 64", groups)
				}
			}
		})
	}
}

func BenchmarkParityAggregatePage(b *testing.B) {
	benchmarkParityAggregatePage(b,
		`SELECT id, COUNT(*) AS n, SUM(score) AS total FROM bench
			GROUP BY id ORDER BY n DESC, total DESC, id LIMIT 20 OFFSET 100`,
		parityRows, 1, 20, 100, func(b *testing.B, db *sql.DB, e parityEngine) {
			seedRows(b, db, e, parityRows)
		})
}

func BenchmarkParityShuffledAggregatePage(b *testing.B) {
	const groups, groupSize = parityRows / 4, 4
	benchmarkParityAggregatePage(b,
		`SELECT bucket, COUNT(*) AS n, SUM(score) AS total FROM bench
			GROUP BY bucket ORDER BY n DESC, total DESC, bucket LIMIT 20 OFFSET 100`,
		groups, groupSize, 20, 100, func(b *testing.B, db *sql.DB, e parityEngine) {
			seedRowsWithValues(b, db, e, parityRows, func(i int) (float64, int) {
				bucket := (i * 1723) % groups
				return float64(bucket) * 1.5, bucket
			})
		})
}

func BenchmarkParityDeepAggregatePage(b *testing.B) {
	benchmarkParityAggregatePage(b,
		`SELECT id, COUNT(*) AS n, SUM(score) AS total FROM bench
			GROUP BY id ORDER BY n DESC, total DESC, id LIMIT 20 OFFSET 9500`,
		parityRows, 1, 20, 9500, func(b *testing.B, db *sql.DB, e parityEngine) {
			seedRows(b, db, e, parityRows)
		})
}

func BenchmarkParityOrderedAggregate(b *testing.B) {
	benchmarkParityAggregatePage(b,
		`SELECT id, COUNT(*) AS n, SUM(score) AS total FROM bench
			GROUP BY id ORDER BY n DESC, total DESC, id`,
		parityRows, 1, parityRows, 0, func(b *testing.B, db *sql.DB, e parityEngine) {
			seedRows(b, db, e, parityRows)
		})
}

func benchmarkParityAggregatePage(b *testing.B, query string, groupCount, groupSize, limit, offset int, seed func(*testing.B, *sql.DB, parityEngine)) {
	b.Helper()
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			seed(b, db, e)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := db.Query(query)
				if err != nil {
					b.Fatal(err)
				}
				groups := 0
				for rows.Next() {
					var id, n int
					var total float64
					if err := rows.Scan(&id, &n, &total); err != nil {
						_ = rows.Close()
						b.Fatal(err)
					}
					if want := groupCount - 1 - offset - groups; id != want || n != groupSize || total != float64(want)*1.5*float64(groupSize) {
						_ = rows.Close()
						b.Fatalf("group %d = (%d, %d, %g), want (%d, %d, %g)", groups, id, n, total, want, groupSize, float64(want)*1.5*float64(groupSize))
					}
					groups++
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
				if groups != limit {
					b.Fatalf("aggregate page returned %d groups, want %d", groups, limit)
				}
			}
		})
	}
}

func BenchmarkParityJoin(b *testing.B) {
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			seedRows(b, db, e, parityRows)
			seedJoinBuckets(b, db, e)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := db.Query(`SELECT k.label AS label, COUNT(*) AS n
					FROM bench AS v JOIN buckets AS k ON v.bucket = k.bucket
					GROUP BY k.label`)
				if err != nil {
					b.Fatalf("join: %v", err)
				}
				groups := 0
				for rows.Next() {
					var label string
					var n int64
					if err := rows.Scan(&label, &n); err != nil {
						_ = rows.Close()
						b.Fatalf("scan: %v", err)
					}
					groups++
				}
				_ = rows.Close()
				if groups != 64 {
					b.Fatalf("join returned %d groups, want 64", groups)
				}
			}
		})
	}
}

func seedJoinBuckets(b *testing.B, db *sql.DB, e parityEngine) {
	b.Helper()
	mustExec(b, db, e.createBuckets)
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 64; i++ {
		if _, err := tx.Exec(`INSERT INTO buckets (bucket, label) VALUES (?, ?)`, i, fmt.Sprintf("b%d", i)); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkParityJoinAggregatePage(b *testing.B) {
	const limit, offset = 10, 5
	type group struct {
		label string
		count int
		total float64
	}
	want := make([]group, 64)
	for bucket := range want {
		count := (parityRows-1-bucket)/64 + 1
		total := 1.5 * float64(count*bucket+64*count*(count-1)/2)
		want[bucket] = group{label: fmt.Sprintf("b%d", bucket), count: count, total: total}
	}
	sort.Slice(want, func(i, j int) bool {
		if want[i].total == want[j].total {
			return want[i].label < want[j].label
		}
		return want[i].total > want[j].total
	})
	want = want[offset : offset+limit]
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			seedRows(b, db, e, parityRows)
			seedJoinBuckets(b, db, e)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := db.Query(`SELECT k.label AS label, COUNT(*) AS n, SUM(v.score) AS total
					FROM bench AS v JOIN buckets AS k ON v.bucket = k.bucket
					GROUP BY k.label ORDER BY total DESC, label LIMIT 10 OFFSET 5`)
				if err != nil {
					b.Fatal(err)
				}
				n := 0
				for rows.Next() {
					var got group
					if err := rows.Scan(&got.label, &got.count, &got.total); err != nil {
						_ = rows.Close()
						b.Fatal(err)
					}
					if n >= len(want) || got != want[n] {
						_ = rows.Close()
						b.Fatalf("unexpected group %d: %+v, want page %+v", n, got, want)
					}
					n++
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
				if n != len(want) {
					b.Fatalf("join aggregate page returned %d groups, want %d", n, len(want))
				}
			}
		})
	}
}

// ── Vector search ─────────────────────────────────────────────────────────

const (
	parityVecRows = 10_000
	parityVecDim  = 128
	parityVecTopK = 10
)

func parityVectors(n, dim int) [][]float64 {
	rng := rand.New(rand.NewSource(42))
	out := make([][]float64, n)
	for i := range out {
		v := make([]float64, dim)
		var norm float64
		for j := range v {
			v[j] = rng.NormFloat64()
			norm += v[j] * v[j]
		}
		norm = math.Sqrt(norm)
		for j := range v {
			v[j] /= norm
		}
		out[i] = v
	}
	return out
}

func vectorJSON(b *testing.B, v []float64) string {
	b.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		b.Fatal(err)
	}
	return string(raw)
}

// vectorBlob encodes a vector the way an application storing embeddings in
// SQLite without a vector extension would: packed little-endian float32.
func vectorBlob(v []float64) []byte {
	out := make([]byte, 4*len(v))
	for i, f := range v {
		binary.LittleEndian.PutUint32(out[4*i:], math.Float32bits(float32(f)))
	}
	return out
}

func vectorFromBlob(raw []byte, dst []float32) []float32 {
	dst = dst[:0]
	for i := 0; i+4 <= len(raw); i += 4 {
		dst = append(dst, math.Float32frombits(binary.LittleEndian.Uint32(raw[i:])))
	}
	return dst
}

// BenchmarkParityVectorTopK compares tinySQL's in-engine k-NN against the only
// thing plain SQLite can do: return every stored vector and rank them in the
// application. Both sides are in-memory, so this measures search work rather
// than storage.
//
// The two are not the same operation and the numbers should not be read as
// "engine A's k-NN is faster than engine B's" — SQLite has no k-NN here. What
// the comparison shows is the cost an application pays for that missing
// capability.
func BenchmarkParityVectorTopK(b *testing.B) {
	vectors := parityVectors(parityVecRows, parityVecDim)
	query := parityVectors(1, parityVecDim)[0]

	b.Run("tinySQL/mem-VEC_SEARCH-flat", func(b *testing.B) {
		db := openParity(b, "tinysql", "mem://?tenant=default")
		mustExec(b, db, `CREATE TABLE docs (id INT, embedding VECTOR)`)
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		for i, v := range vectors {
			if _, err := tx.Exec(`INSERT INTO docs (id, embedding) VALUES (?, VEC_FROM_JSON(?))`,
				i, vectorJSON(b, v)); err != nil {
				_ = tx.Rollback()
				b.Fatalf("insert vector %d: %v", i, err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
		queryJSON := vectorJSON(b, query)
		// Build the column cache outside the timed loop so the first iteration
		// does not carry a one-time cost the rest do not.
		if _, err := db.Exec(`SELECT * FROM VEC_WARM('docs', 'embedding', 'cosine', 'flat')`); err != nil {
			b.Logf("VEC_WARM unavailable, first iteration includes cache build: %v", err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rows, err := db.Query(
				`SELECT id, _vec_similarity FROM VEC_SEARCH('docs', 'embedding', VEC_FROM_JSON(?), ?, 'cosine')`,
				queryJSON, parityVecTopK)
			if err != nil {
				b.Fatalf("vec_search: %v", err)
			}
			n := 0
			for rows.Next() {
				var id int64
				var sim float64
				if err := rows.Scan(&id, &sim); err != nil {
					_ = rows.Close()
					b.Fatalf("scan: %v", err)
				}
				n++
			}
			_ = rows.Close()
			if n != parityVecTopK {
				b.Fatalf("vec_search returned %d rows, want %d", n, parityVecTopK)
			}
		}
	})

	b.Run("SQLite/mem-app-scan", func(b *testing.B) {
		db := openParity(b, "sqlite", ":memory:")
		mustExec(b, db, `CREATE TABLE docs (id INTEGER PRIMARY KEY, embedding BLOB)`)
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		for i, v := range vectors {
			if _, err := tx.Exec(`INSERT INTO docs (id, embedding) VALUES (?, ?)`, i, vectorBlob(v)); err != nil {
				_ = tx.Rollback()
				b.Fatalf("insert vector %d: %v", i, err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
		q32 := make([]float32, parityVecDim)
		for i, f := range query {
			q32[i] = float32(f)
		}
		type scored struct {
			id  int64
			sim float32
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rows, err := db.Query(`SELECT id, embedding FROM docs`)
			if err != nil {
				b.Fatalf("scan query: %v", err)
			}
			best := make([]scored, 0, parityVecTopK+1)
			buf := make([]float32, 0, parityVecDim)
			for rows.Next() {
				var id int64
				var raw []byte
				if err := rows.Scan(&id, &raw); err != nil {
					_ = rows.Close()
					b.Fatalf("scan: %v", err)
				}
				buf = vectorFromBlob(raw, buf)
				var dot float32
				for j, f := range buf {
					dot += f * q32[j]
				}
				// Insertion sort into a bounded top-k, the same shape a real
				// application would use.
				if len(best) < parityVecTopK || dot > best[len(best)-1].sim {
					best = append(best, scored{id: id, sim: dot})
					sort.Slice(best, func(a, b int) bool { return best[a].sim > best[b].sim })
					if len(best) > parityVecTopK {
						best = best[:parityVecTopK]
					}
				}
			}
			_ = rows.Close()
			if len(best) != parityVecTopK {
				b.Fatalf("app scan produced %d results, want %d", len(best), parityVecTopK)
			}
		}
	})
}
