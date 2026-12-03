package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestAdvancedWALRepairsTornTailBeforeAppending(t *testing.T) {
	t.Run("small", func(t *testing.T) { testAdvancedWALRepairsTornTail(t, 0) })
	t.Run("large", func(t *testing.T) { testAdvancedWALRepairsTornTail(t, 144<<10) })
}

func testAdvancedWALRepairsTornTail(t *testing.T, payloadSize int) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "primary.wal")
	payload := bytes.Repeat([]byte("x"), payloadSize)
	open := func() *AdvancedWAL {
		t.Helper()
		wal, err := OpenAdvancedWAL(AdvancedWALConfig{Path: path, SyncMode: WALSyncNormal})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
		return wal
	}
	appendRow := func(wal *AdvancedWAL, tx TxID) LSN {
		t.Helper()
		if _, err := wal.LogBegin(tx); err != nil {
			t.Fatal(err)
		}
		cols := []Column{{Name: "id", Type: IntType}, {Name: "payload", Type: BlobType}}
		if _, err := wal.LogInsert(tx, "default", "events", int64(tx)-1, []any{int(tx), payload}, cols); err != nil {
			t.Fatal(err)
		}
		commit, err := wal.LogCommit(tx)
		if err != nil {
			t.Fatal(err)
		}
		return commit
	}
	recoverRows := func(wal *AdvancedWAL, want int) {
		t.Helper()
		db := NewDB()
		defer db.Close()
		if replayed, err := wal.Recover(db); err != nil || replayed != want {
			t.Fatalf("recover: replayed=%d want=%d err=%v", replayed, want, err)
		}
		if table, err := db.Get("default", "events"); err != nil || len(table.Rows) != want {
			t.Fatalf("recover table: %v, err=%v", table, err)
		}
	}

	wal := open()
	cursor := appendRow(wal, 1)
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	clean, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// The next Gob message declares 127 bytes, but the write stops early.
	torn := append(bytes.Clone(clean), 0x7f, 0x7f, 0x7f)
	if err := os.WriteFile(path, torn, 0o644); err != nil {
		t.Fatal(err)
	}
	wal = open()
	recoverRows(wal, 1)
	if repaired, err := os.ReadFile(path); err != nil || !bytes.Equal(repaired, clean) || wal.bytes.n != int64(len(clean)) {
		t.Fatalf("expected WAL to end exactly at the last complete record: len=%d counter=%d err=%v", len(repaired), wal.bytes.n, err)
	}
	appendRow(wal, 2)
	records, _, err := ReadCommittedSince(wal, uint64(cursor))
	if err != nil || len(records) != 1 {
		t.Fatalf("feed after repair: records=%d err=%v", len(records), err)
	}
	image := records[0].AfterImage
	if len(image) != 2 || image[0] != 2 {
		t.Fatalf("feed returned the wrong appended row: %v", image)
	}
	if got, _ := image[1].([]byte); !bytes.Equal(got, payload) {
		t.Fatal("feed changed the appended payload")
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	recoverRows(open(), 2)
}

func TestReplicaLateCommitRequiresBootstrapBeforeAndAfterRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "primary.wal")
	config := AdvancedWALConfig{Path: path, SyncMode: WALSyncNormal}
	open := func() *AdvancedWAL {
		t.Helper()
		wal, err := OpenAdvancedWAL(config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
		return wal
	}
	wal := open()
	cols := []Column{{Name: "id", Type: IntType}}
	appendRow := func(tx TxID, table string) LSN {
		t.Helper()
		if _, err := wal.LogBegin(tx); err != nil {
			t.Fatal(err)
		}
		lsn, err := wal.LogInsert(tx, "default", table, 0, []any{int(tx)}, cols)
		if err != nil {
			t.Fatal(err)
		}
		return lsn
	}
	commit := func(tx TxID) LSN {
		t.Helper()
		lsn, err := wal.LogCommit(tx)
		if err != nil {
			t.Fatal(err)
		}
		return lsn
	}

	appendRow(1, "slow")
	fastRow := appendRow(2, "fast")
	fastCommit := commit(2)
	records, cursor, err := ReadCommittedSince(wal, 0)
	if err != nil || len(records) != 1 || cursor != uint64(fastRow) {
		t.Fatalf("feed while slow transaction still open: records=%d cursor=%d err=%v", len(records), cursor, err)
	}
	lateCommit := commit(1)
	checkFence := func() {
		t.Helper()
		for _, since := range []uint64{cursor, uint64(fastCommit)} {
			records, got, err := ReadCommittedSince(wal, since)
			if !errors.Is(err, ErrReplicaTooFarBehind) || len(records) != 0 || got != since {
				t.Fatalf("cursor %d missed late COMMIT: returned %d records, cursor %d, err=%v", since, len(records), got, err)
			}
		}
	}
	checkFence()

	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	wal = open()
	primary := NewDB()
	defer primary.Close()
	if replayed, err := wal.Recover(primary); err != nil || replayed != 2 {
		t.Fatalf("recover: replayed=%d err=%v", replayed, err)
	}
	checkFence()

	image, since, epoch, err := SnapshotWithWatermark(primary, wal)
	if err != nil || since != uint64(lateCommit) {
		t.Fatalf("bootstrap after fence: watermark=%d err=%v", since, err)
	}
	replica, err := LoadFromBytes(image)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	if err := InitializeReplicaState(replica, epoch, since); err != nil {
		t.Fatal(err)
	}
	appendRow(3, "next")
	commit(3)
	records, _, err = ReadCommittedSince(wal, since)
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := ApplyReplicaWALRecords(replica, epoch, records); err != nil || applied != 1 {
		t.Fatalf("apply since new bootstrap: applied=%d err=%v", applied, err)
	}
	for _, name := range []string{"slow", "fast", "next"} {
		if table, err := replica.Get("default", name); err != nil || len(table.Rows) != 1 {
			t.Fatalf("replica table %s: %v, err=%v", name, table, err)
		}
	}

	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	wal = open()
	recovered := NewDB()
	defer recovered.Close()
	if replayed, err := wal.Recover(recovered); err != nil || replayed != 3 {
		t.Fatalf("recover across appended Gob streams: replayed=%d err=%v", replayed, err)
	}
	if table, err := recovered.Get("default", "next"); err != nil || len(table.Rows) != 1 {
		t.Fatalf("recovered table next: %v, err=%v", table, err)
	}
}

func TestReplicaFeedRejectsTruncatedDurableWALWithoutAdvancing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "primary.wal")
	wal, err := OpenAdvancedWAL(AdvancedWALConfig{Path: path, SyncMode: WALSyncNormal})
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	for tx := TxID(1); tx <= 2; tx++ {
		if _, err := wal.LogBegin(tx); err != nil {
			t.Fatal(err)
		}
		if _, err := wal.LogInsert(tx, "default", "events", int64(tx)-1, []any{int(tx)}, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := wal.LogCommit(tx); err != nil {
			t.Fatal(err)
		}
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, fi.Size()-1); err != nil {
		t.Fatal(err)
	}
	if rows, cursor, err := ReadCommittedSince(wal, 0); !errors.Is(err, ErrReplicaWALCorrupt) || len(rows) != 0 || cursor != 0 {
		t.Fatalf("corrupt feed: rows=%d cursor=%d err=%v", len(rows), cursor, err)
	}
	if rows, cursor, err := ReadCommittedSince(wal, 99); !errors.Is(err, ErrReplicaTooFarBehind) || len(rows) != 0 || cursor != 99 {
		t.Fatalf("future cursor: rows=%d cursor=%d err=%v", len(rows), cursor, err)
	}
}

func TestReplicaScopedRollbackRemovesNewTablesAndRestoresRows(t *testing.T) {
	db := NewDB()
	defer db.Close()
	cols := []Column{{Name: "id", Type: IntType}}
	existing := NewTable("events", cols, false)
	existing.Rows = [][]any{{1}}
	if err := db.Put("default", existing); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("default", NewTable("untouched", cols, false)); err != nil {
		t.Fatal(err)
	}
	idx := &SecondaryIndex{Name: "unique_id", Columns: []string{"id"}, Unique: true}
	existing.Indexes[idx.Name] = idx
	if err := existing.RebuildSecondaryIndexes(); err != nil {
		t.Fatal(err)
	}
	if err := InitializeReplicaState(db, 7, 9); err != nil {
		t.Fatal(err)
	}
	db.LockContentForRead()
	snapshot, release := db.SnapshotForReadTxShared()
	db.UnlockContentForRead()
	defer release()

	records := []WALRecord{
		{LSN: 10, OpType: WALOpInsert, Tenant: "newtenant", Table: "newtable", AfterImage: []any{5}, Columns: cols},
		{LSN: 11, OpType: WALOpInsert, Tenant: "default", Table: "newtable", AfterImage: []any{6}, Columns: cols},
		{LSN: 12, OpType: WALOpInsert, Tenant: "DEFAULT", Table: "Events", AfterImage: []any{2}},
		{LSN: 13, OpType: WALOpInsert, Tenant: "default", Table: "events", AfterImage: []any{1}},
	}
	if applied, err := ApplyReplicaWALRecords(db, 7, records); err == nil || applied != 0 {
		t.Fatalf("replica accepted duplicate unique index values: applied=%d err=%v", applied, err)
	}
	if _, exists := db.tenants["newtenant"]; exists {
		t.Fatal("failed batch retained the newly created tenant")
	}
	if _, err := db.Get("default", "newtable"); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("failed batch retained the newly created table: %v", err)
	}
	got, err := db.Get("default", "events")
	if err != nil || len(got.Rows) != 1 || got.Rows[0][0] != 1 {
		t.Fatalf("failed batch changed initial table: %v, err=%v", got, err)
	}
	if _, cursor := ReplicaApplyWatermark(db); cursor != 9 {
		t.Fatalf("failed batch advanced cursor to %d", cursor)
	}
	records[3].AfterImage = []any{3}
	if applied, err := ApplyReplicaWALRecords(db, 7, records); err != nil || applied != len(records) {
		t.Fatalf("retry after rollback: applied=%d err=%v", applied, err)
	}
	if _, err := snapshot.Get("default", "newtable"); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("replica apply changed the transaction snapshot's table directory: %v", err)
	}
	if table, err := snapshot.Get("default", "events"); err != nil || table != existing || len(table.Rows) != 1 || table.Rows[0][0] != 1 {
		t.Fatalf("replica apply changed the transaction snapshot's table: %v, err=%v", table, err)
	}
}
