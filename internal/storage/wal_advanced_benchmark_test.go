package storage

import (
	"encoding/gob"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// benchWALCols is a representative row shape: an int id, a string name, and a
// float64 amount — the same scalar mix that dominates real WAL traffic and
// that hashWALValue/calculateChecksum now fast-path instead of going through
// fmt.Fprintf's reflection.
var benchWALCols = []Column{
	{Name: "id", Type: IntType},
	{Name: "name", Type: StringType},
	{Name: "amount", Type: FloatType},
}

func benchWALRow(i int) []any {
	return []any{int64(i), fmt.Sprintf("name-%d", i), float64(i) * 1.5}
}

// BenchmarkAdvancedWALCalculateChecksum isolates calculateChecksum from disk
// I/O, directly measuring the hashWALValue/column-descriptor fast paths that
// run on every logged column of every insert/update/delete.
func BenchmarkAdvancedWALCalculateChecksum(b *testing.B) {
	wal := &AdvancedWAL{}
	before := benchWALRow(1)
	after := benchWALRow(2)
	record := &WALRecord{
		LSN:         1,
		TxID:        1,
		OpType:      WALOpUpdate,
		Tenant:      "default",
		Table:       "bench",
		RowID:       1,
		BeforeImage: before,
		AfterImage:  after,
		Columns:     benchWALCols,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = wal.calculateChecksum(record)
	}
}

func BenchmarkAdvancedWALEventChecksum(b *testing.B) {
	wal := &AdvancedWAL{}
	record := &WALRecord{
		LSN: 1, TxID: 1, OpType: WALOpInsert, Tenant: "default", Table: "events", RowID: 1,
		AfterImage: []any{int64(1), time.Unix(1700000000, 123), strings.Repeat("event message ", 64)},
		Columns:    []Column{{Name: "id", Type: IntType}, {Name: "created_at", Type: DateTimeType}, {Name: "message", Type: TextType}},
	}
	b.ReportAllocs()
	for b.Loop() {
		wal.calculateChecksum(record)
	}
}

// benchWALBlobCols is a row shape carrying a BLOB and a narrow-int column.
var benchWALBlobCols = []Column{
	{Name: "id", Type: IntType},
	{Name: "flags", Type: Uint32Type},
	{Name: "payload", Type: BlobType},
}

func benchWALBlobRow(i int) []any {
	payload := make([]byte, 256)
	for j := range payload {
		payload[j] = byte((i + j) % 256)
	}
	return []any{int64(i), uint32(i), payload}
}

// BenchmarkAdvancedWALCalculateChecksumBlob isolates calculateChecksum for a
// row carrying both a narrow-int and a BLOB column (see benchWALBlobCols).
func BenchmarkAdvancedWALCalculateChecksumBlob(b *testing.B) {
	benchmarkAdvancedWALBlobChecksum(b, benchWALBlobRow(1), benchWALBlobRow(2))
}

func BenchmarkAdvancedWALCalculateChecksumPaddedBlob(b *testing.B) {
	before := benchWALBlobRow(1)
	after := benchWALBlobRow(2)
	clear(before[2].([]byte)[8:])
	clear(after[2].([]byte)[8:])
	benchmarkAdvancedWALBlobChecksum(b, before, after)
}

func benchmarkAdvancedWALBlobChecksum(b *testing.B, before, after []any) {
	b.Helper()
	wal := &AdvancedWAL{}
	record := &WALRecord{
		LSN:         1,
		TxID:        1,
		OpType:      WALOpUpdate,
		Tenant:      "default",
		Table:       "bench",
		RowID:       1,
		BeforeImage: before,
		AfterImage:  after,
		Columns:     benchWALBlobCols,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = wal.calculateChecksum(record)
	}
}

// BenchmarkAdvancedWALLogInsert measures single-row insert-transaction
// logging throughput end to end (LogBegin+LogInsert+LogCommit), the
// dominant per-statement cost for autocommit writes.
func BenchmarkAdvancedWALLogInsert(b *testing.B) {
	walPath := filepath.Join(b.TempDir(), "bench.wal")
	wal, err := OpenAdvancedWAL(AdvancedWALConfig{Path: walPath, CheckpointEvery: 1 << 30})
	if err != nil {
		b.Fatalf("open wal: %v", err)
	}
	defer wal.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		txID := wal.NewAutoTxID()
		if _, err := wal.LogBegin(txID); err != nil {
			b.Fatalf("log begin: %v", err)
		}
		if _, err := wal.LogInsert(txID, "default", "bench", int64(i), benchWALRow(i), benchWALCols); err != nil {
			b.Fatalf("log insert: %v", err)
		}
		if _, err := wal.LogCommit(txID); err != nil {
			b.Fatalf("log commit: %v", err)
		}
	}
}

func BenchmarkAdvancedWALReadRecent(b *testing.B) {
	const transactions = 4000
	const batchSize = 16
	wal, err := OpenAdvancedWAL(AdvancedWALConfig{
		Path:     filepath.Join(b.TempDir(), "feed.wal"),
		SyncMode: WALSyncNormal,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = wal.Close() })
	var since, last LSN
	for i := range transactions {
		txID := wal.NewAutoTxID()
		if _, err := wal.LogBegin(txID); err != nil {
			b.Fatal(err)
		}
		last, err = wal.LogInsert(txID, "default", "bench", int64(i), benchWALRow(i), benchWALCols)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := wal.LogCommit(txID); err != nil {
			b.Fatal(err)
		}
		if i == transactions-batchSize-1 {
			since = last
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		records, resume, err := ReadCommittedSince(wal, uint64(since))
		if err != nil || len(records) != batchSize || resume != uint64(last) {
			b.Fatalf("returned %d records through LSN %d: %v", len(records), resume, err)
		}
	}
}

// BenchmarkAdvancedWALRecoverManySmallTx replays a WAL of many small
// single-row insert transactions against a table that already holds a large
// number of rows and a secondary index — the scenario where Recover
// previously paid for a full RebuildSecondaryIndexes (O(rows log rows)) after
// every single replayed op instead of once for the whole replay.
func BenchmarkAdvancedWALRecoverManySmallTx(b *testing.B) {
	const baseRows = 4000
	const walTxCount = 300

	dir := b.TempDir()
	walPath := filepath.Join(dir, "recover_bench.wal")

	// Build the WAL file once: walTxCount single-row insert transactions.
	{
		wal, err := OpenAdvancedWAL(AdvancedWALConfig{Path: walPath, CheckpointEvery: 1 << 30})
		if err != nil {
			b.Fatalf("open wal: %v", err)
		}
		for i := 0; i < walTxCount; i++ {
			txID := wal.NewAutoTxID()
			rowID := int64(baseRows + i)
			if _, err := wal.LogBegin(txID); err != nil {
				b.Fatalf("log begin: %v", err)
			}
			if _, err := wal.LogInsert(txID, "default", "bench", rowID, benchWALRow(int(rowID)), benchWALCols); err != nil {
				b.Fatalf("log insert: %v", err)
			}
			if _, err := wal.LogCommit(txID); err != nil {
				b.Fatalf("log commit: %v", err)
			}
		}
		if err := wal.Close(); err != nil {
			b.Fatalf("close wal: %v", err)
		}
	}

	newBaseDB := func() *DB {
		db := NewDB()
		table := NewTable("bench", benchWALCols, false)
		for i := 0; i < baseRows; i++ {
			table.Rows = append(table.Rows, benchWALRow(i))
		}
		if err := table.CreateSecondaryIndex("idx_name", []string{"name"}, false); err != nil {
			b.Fatalf("create secondary index: %v", err)
		}
		if err := table.RebuildSecondaryIndexes(); err != nil {
			b.Fatalf("rebuild secondary indexes: %v", err)
		}
		if err := db.Put("default", table); err != nil {
			b.Fatalf("put table: %v", err)
		}
		return db
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		db := newBaseDB()
		wal, err := OpenAdvancedWAL(AdvancedWALConfig{Path: walPath, CheckpointEvery: 1 << 30})
		if err != nil {
			b.Fatalf("open wal: %v", err)
		}
		b.StartTimer()

		if _, err := wal.Recover(db); err != nil {
			b.Fatalf("recover: %v", err)
		}

		b.StopTimer()
		_ = wal.Close()
		b.StartTimer()
	}
}

func BenchmarkAdvancedWALRecoverAutocommit(b *testing.B) {
	const transactions = 8192
	path := filepath.Join(b.TempDir(), "recover.wal")
	file, err := os.Create(path)
	if err != nil {
		b.Fatal(err)
	}
	// Build the fixture with the normal record encoder and checksum. The
	// benchmark measures replay and does not need a sync per fixture commit.
	writer := AdvancedWAL{encoder: gob.NewEncoder(file)}
	for i := range transactions {
		txID, start := TxID(i+1), LSN(3*i+1)
		insert := WALRecord{LSN: start + 1, TxID: txID, OpType: WALOpInsert, Tenant: "default", Table: "bench", RowID: int64(i), AfterImage: benchWALRow(i)}
		if i == 0 {
			insert.Columns = benchWALCols
		}
		for _, record := range []WALRecord{
			{LSN: start, TxID: txID, OpType: WALOpBegin},
			insert,
			{LSN: start + 2, TxID: txID, OpType: WALOpCommit},
		} {
			if err := writer.writeRecord(record); err != nil {
				b.Fatal(err)
			}
		}
	}
	if err := file.Close(); err != nil {
		b.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(info.Size())
	b.ReportAllocs()
	for b.Loop() {
		db := NewDB()
		wal := AdvancedWAL{path: path, bytes: &countingWriter{n: info.Size()}}
		recovered, err := wal.Recover(db)
		if err != nil || recovered != transactions {
			b.Fatalf("recovered %d operations: %v", recovered, err)
		}
	}
}
