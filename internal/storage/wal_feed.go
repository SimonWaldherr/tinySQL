// Primitives for a one-way replication feed built on top of AdvancedWAL:
// reading committed-only records since some LSN watermark, applying a
// received record on the subscriber side, and taking a snapshot tagged with
// the watermark a feed should resume from.
package storage

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
)

// ErrReplicaTooFarBehind asks a replica to re-bootstrap when its cursor cannot
// be served safely. This includes checkpointed data and changes whose physical
// row LSNs are older than an already advertised COMMIT watermark.
var ErrReplicaTooFarBehind = errors.New("replica WAL cursor is outside retained incremental history; a full re-bootstrap is required")

// ErrReplicaWALCorrupt reports an unreadable, missing, or invalid record in the
// durable part of the WAL. The feed never acknowledges a partial batch.
var ErrReplicaWALCorrupt = errors.New("replica feed cannot read the durable WAL")

// ErrReplicaEpochMismatch rejects applying a change batch from a different
// primary WAL incarnation than the snapshot the receiver bootstrapped from.
// The server normally catches this before it reaches storage, but enforcing it
// here as well makes the package API safe for callers that consume a feed
// directly rather than through cmd/server.
var ErrReplicaEpochMismatch = errors.New("replica WAL epoch does not match its bootstrap snapshot")

// ErrReplicaWALOrder rejects a malformed or out-of-order committed-record
// batch. A feed may legitimately omit BEGIN/COMMIT marker LSNs, so this is a
// strict ordering check rather than a false requirement for contiguous LSNs.
var ErrReplicaWALOrder = errors.New("replica WAL records are not strictly ordered")

// ReadCommittedSince returns every WALRecord belonging to a COMMITTED
// transaction in wal's on-disk log whose LSN is greater than sinceLSN, in
// LSN order, plus the resume LSN a caller should pass as sinceLSN on its
// next call (the highest LSN returned, or sinceLSN unchanged if nothing new
// was found).
//
// Records belonging to a transaction that aborts, or that never reaches a
// terminal BEGIN/COMMIT/ABORT state (e.g. a crash mid-transaction, or a
// transaction still open at the moment this is called), are never
// returned — operations are buffered per transaction as they're read and
// only released into the result once that transaction's COMMIT record is
// seen, mirroring exactly how Recover distinguishes committed from
// pending/aborted transactions before replaying anything. A replication
// feed must never apply an uncommitted operation, so this filtering is not
// optional.
//
// Like Recover, a record at or below wal's checkpoint watermark is skipped:
// it is already reflected in the checkpoint snapshot loaded when the WAL was
// opened, and would only still be on disk because of a crash between that
// snapshot's save and the WAL truncation that normally removes it.
//
// ReadCommittedSince holds wal's lock for the duration of the read, the same
// as Recover, so it does not observe a WAL file mid-write.
func ReadCommittedSince(wal *AdvancedWAL, sinceLSN uint64) ([]WALRecord, uint64, error) {
	if wal == nil {
		return nil, sinceLSN, errors.New("nil advanced WAL")
	}
	wal.mu.Lock()
	defer wal.mu.Unlock()

	// Compares against checkpointDataWatermark, not checkpointWatermark: for
	// ordinary row work it is the final real operation LSN the snapshot
	// contains, while the latter is the later checkpoint marker. A feed resume
	// token is likewise an operation LSN, so comparing against the marker would
	// reject a replica that already has all row state. Metadata-only checkpoints
	// deliberately store their marker in checkpointDataWatermark because no
	// incremental record can reconstruct their schema/catalog mutation.
	if sinceLSN < uint64(wal.checkpointDataWatermark) {
		return nil, sinceLSN, ErrReplicaTooFarBehind
	}
	if sinceLSN < uint64(wal.replicaRebootstrapLSN) {
		return nil, sinceLSN, fmt.Errorf("%w: overlapping transaction committed at LSN %d", ErrReplicaTooFarBehind, wal.replicaRebootstrapLSN)
	}
	if sinceLSN > uint64(max(wal.flushedLSN, wal.checkpointWatermark, wal.checkpointDataWatermark)) {
		return nil, sinceLSN, fmt.Errorf("%w: cursor %d is ahead of the source", ErrReplicaTooFarBehind, sinceLSN)
	}
	// The descriptor may contain a partial record from a later, uncommitted
	// transaction. Stop at the last successfully flushed COMMIT instead of
	// treating that buffered tail as durable when declaring corruption.
	if wal.flushedLSN <= wal.checkpointWatermark || sinceLSN == uint64(wal.flushedLSN) {
		return nil, sinceLSN, nil
	}

	file, err := os.Open(wal.path)
	if err != nil {
		return nil, sinceLSN, fmt.Errorf("%w: %w", ErrReplicaWALCorrupt, err)
	}
	defer func() { _ = file.Close() }()

	dec := wal.newRecordDecoder(file)

	// As in Recover, each transaction buffers operations until its COMMIT.
	pending := make(map[TxID][]WALRecord)

	var results []WALRecord
	var record WALRecord
	var last LSN

	for last < wal.flushedLSN {
		if decErr := dec.decode(&record); decErr != nil {
			return nil, sinceLSN, fmt.Errorf("%w: after LSN %d, expected commit through LSN %d: %w", ErrReplicaWALCorrupt, last, wal.flushedLSN, decErr)
		}

		if record.Checksum != wal.calculateChecksum(&record) && record.Checksum != wal.legacyChecksum(&record) {
			return nil, sinceLSN, fmt.Errorf("%w: checksum mismatch at LSN %d", ErrReplicaWALCorrupt, record.LSN)
		}
		if record.LSN <= last || record.LSN > wal.flushedLSN || (record.LSN == wal.flushedLSN && record.OpType != WALOpCommit) {
			return nil, sinceLSN, fmt.Errorf("%w: unexpected record at LSN %d", ErrReplicaWALCorrupt, record.LSN)
		}
		last = record.LSN

		if record.LSN <= wal.checkpointWatermark {
			continue
		}

		switch record.OpType {
		case WALOpBegin:
			pending[record.TxID] = nil

		case WALOpInsert, WALOpUpdate, WALOpDelete:
			if ops, exists := pending[record.TxID]; exists && uint64(record.LSN) > sinceLSN {
				pending[record.TxID] = append(ops, record)
			}

		case WALOpCommit:
			if ops, exists := pending[record.TxID]; exists {
				results = append(results, ops...)
				delete(pending, record.TxID)
			}

		case WALOpAbort:
			delete(pending, record.TxID)

		case WALOpCheckpoint:
			clear(pending)
		default:
			return nil, sinceLSN, fmt.Errorf("%w: unknown operation at LSN %d", ErrReplicaWALCorrupt, record.LSN)
		}
	}

	sort.Slice(results, func(i, j int) bool { return results[i].LSN < results[j].LSN })

	resume := sinceLSN
	if len(results) > 0 {
		resume = uint64(results[len(results)-1].LSN)
	}

	return results, resume, nil
}

// ApplyWALRecord applies one already-committed row operation under DB's
// content write lock. It remains as the compatibility API for embedders; feed
// consumers should prefer ApplyReplicaWALRecords so one response becomes one
// reader-visible atomic batch and duplicate delivery is harmless.
func ApplyWALRecord(db *DB, record *WALRecord) (*Table, error) {
	if db == nil || record == nil {
		return nil, errors.New("nil database or WAL record")
	}
	db.LockContentForWrite()
	defer db.UnlockContentForWrite()
	// Direct streams retain their source *Table after releasing contentMu.
	// Keep that source immutable even when an embedder applies one record via
	// this compatibility API rather than through engine.Execute.
	db.DetachPinnedTableForWrite(record.Tenant, record.Table)
	table, err := applyOperation(db, record)
	if err != nil {
		return nil, err
	}
	if table != nil {
		if err := finalizeReplicaTables(map[*Table]struct{}{table: {}}); err != nil {
			return nil, err
		}
	}
	return table, nil
}

// InitializeReplicaState records the epoch and LSN watermark that accompanied
// a Bootstrap snapshot. It must run immediately after LoadFromBytes and before
// applying changes; together with ApplyReplicaWALRecords it makes a retry of a
// successfully received gRPC response idempotent instead of duplicating its
// INSERT operations.
func InitializeReplicaState(db *DB, epoch, watermark uint64) error {
	if db == nil {
		return errors.New("nil database")
	}
	db.LockContentForWrite()
	defer db.UnlockContentForWrite()
	if db.replicaEpoch != 0 && epoch != db.replicaEpoch {
		return ErrReplicaEpochMismatch
	}
	if watermark < db.replicaAppliedLSN {
		return fmt.Errorf("replica bootstrap watermark %d is behind applied LSN %d", watermark, db.replicaAppliedLSN)
	}
	db.replicaEpoch = epoch
	db.replicaAppliedLSN = watermark
	return nil
}

// ReplicaApplyWatermark returns the in-memory source epoch and highest applied
// operation/Bootstrap LSN. It is primarily useful to package users exposing
// replication health; v1 replicas intentionally bootstrap again on process
// restart, so this state is not persisted separately from their snapshot.
func ReplicaApplyWatermark(db *DB) (epoch, appliedLSN uint64) {
	if db == nil {
		return 0, 0
	}
	db.LockContentForRead()
	defer db.UnlockContentForRead()
	return db.replicaEpoch, db.replicaAppliedLSN
}

// ApplyReplicaWALRecords applies one committed feed batch atomically with
// respect to readers and tracks its source LSN for idempotent retries. The
// input is expected to contain only INSERT/UPDATE/DELETE records from
// ReadCommittedSince; marker records are rejected rather than silently
// treating an unexpected transport payload as a no-op.
//
// The rollback image covers the tables referenced by new records on an
// in-memory replica. A later failure restores all of them before releasing
// the content lock and leaves the resume LSN unchanged.
func ApplyReplicaWALRecords(db *DB, epoch uint64, records []WALRecord) (int, error) {
	if db == nil {
		return 0, errors.New("nil database")
	}
	db.LockContentForWrite()
	defer db.UnlockContentForWrite()

	if db.replicaEpoch != epoch {
		return 0, ErrReplicaEpochMismatch
	}

	firstNew := len(records)
	var previous LSN
	for i := range records {
		record := records[i]
		if record.OpType != WALOpInsert && record.OpType != WALOpUpdate && record.OpType != WALOpDelete {
			return 0, fmt.Errorf("replica record %d has unsupported operation %s", record.LSN, record.OpType)
		}
		if record.LSN == 0 {
			return 0, fmt.Errorf("replica record has zero LSN")
		}
		if previous != 0 && record.LSN <= previous {
			return 0, ErrReplicaWALOrder
		}
		previous = record.LSN
		if firstNew == len(records) && record.LSN > LSN(db.replicaAppliedLSN) {
			firstNew = i
		}
	}
	newRecords := records[firstNew:]
	if len(newRecords) == 0 {
		return 0, nil
	}

	// Detach tables held by streams or transactions before capturing the
	// pointers to restore on failure. Their readers keep the original rows.
	refs := make(map[TableRef]struct{})
	for i := range newRecords {
		ref := TableRef{Tenant: strings.ToLower(newRecords[i].Tenant), Table: strings.ToLower(newRecords[i].Table)}
		if _, found := refs[ref]; !found {
			db.DetachPinnedTableForWrite(ref.Tenant, ref.Table)
			refs[ref] = struct{}{}
		}
	}
	var restore func()
	if db.backend != nil {
		// Embedders may use a storage backend whose table lookup and write
		// paths are broader than the resident directory.
		snapshot := db.SnapshotForStatement()
		defer db.ReleaseStatementSnapshot(snapshot)
		restore = func() { db.RestoreStatementSnapshot(snapshot) }
	} else {
		snapshot := captureReplicaTables(db, refs)
		restore = func() { restoreReplicaTables(db, snapshot) }
	}
	touched := make(map[*Table]struct{})
	rollback := func(err error) (int, error) {
		restore()
		return 0, err
	}

	for i := range newRecords {
		table, err := applyOperation(db, &newRecords[i])
		if err != nil {
			return rollback(fmt.Errorf("apply replica WAL record lsn=%d: %w", newRecords[i].LSN, err))
		}
		if table != nil {
			touched[table] = struct{}{}
		}
	}
	if err := finalizeReplicaTables(touched); err != nil {
		return rollback(fmt.Errorf("finalize replica WAL batch: %w", err))
	}

	db.replicaAppliedLSN = uint64(newRecords[len(newRecords)-1].LSN)
	return len(newRecords), nil
}

type replicaTableState struct {
	tableState
	hadTenant bool
}

func captureReplicaTables(db *DB, refs map[TableRef]struct{}) map[TableRef]replicaTableState {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make(map[TableRef]replicaTableState, len(refs))
	for ref := range refs {
		td := db.tenants[ref.Tenant]
		state := replicaTableState{hadTenant: td != nil}
		if td != nil {
			if table := td.tables[ref.Table]; table != nil {
				state.table = table
				// Replay changes row slots or shifts the outer slice. It
				// never modifies a retained row's cells.
				state.state = cloneTableWithRows(table, slices.Clone(table.Rows), true)
			}
		}
		out[ref] = state
	}
	return out
}

func restoreReplicaTables(db *DB, snapshot map[TableRef]replicaTableState) {
	db.mu.Lock()
	defer db.mu.Unlock()
	for ref, saved := range snapshot {
		if saved.table != nil {
			restoreStatementTable(saved.tableState)
			db.getTenant(ref.Tenant).tables[ref.Table] = saved.table
			continue
		}
		if db.tenants[ref.Tenant] != nil {
			td := db.getTenant(ref.Tenant)
			delete(td.tables, ref.Table)
			if !saved.hadTenant && len(td.tables) == 0 {
				delete(db.tenants, ref.Tenant)
			}
		}
	}
}

// finalizeReplicaTables rebuilds all derived state exactly once per affected
// table. applyOperation intentionally leaves that work to its caller so crash
// recovery and replication can batch thousands of row operations without an
// O(rows log rows) rebuild after each individual change.
func finalizeReplicaTables(touched map[*Table]struct{}) error {
	for table := range touched {
		if err := table.RebuildSecondaryIndexes(); err != nil {
			return err
		}
		table.InvalidateStats()
		table.MarkDirtyFrom(-1)
	}
	return nil
}

// SnapshotWithWatermark takes a consistent snapshot of db together with the
// WAL LSN watermark up to which that snapshot is known to be complete and
// wal's current epoch identifier, for a replication feed to use as its
// starting point (hand the bytes to LoadFromBytes, then call
// ReadCommittedSince(wal, watermark) for everything after). A caller should
// remember epoch alongside watermark and compare it against whatever epoch
// every later GetChangesSince response carries (see cmd/server's Bootstrap/
// GetChangesSince handlers) -- a mismatch means the primary's WAL/checkpoint
// files were wiped or restored from backup, and calling this again for a
// fresh snapshot is the only safe response (see AdvancedWAL.epoch's doc
// comment).
//
// It holds DB's content read lock first and then wal's lock for the whole
// encode. SQL mutations hold the same content lock in write mode across their
// in-memory change and WAL append/commit, so no snapshot can now land between
// those two steps. The lock order matches Checkpoint exactly and is important:
// acquiring wal first and then waiting for DB content would deadlock against a
// writer that already holds content and is trying to append its WAL record.
// The watermark and epoch are read directly from wal's fields because the
// exported accessors take the same non-reentrant mutex.
func SnapshotWithWatermark(db *DB, wal *AdvancedWAL) (data []byte, watermark uint64, epoch uint64, err error) {
	if db == nil || wal == nil {
		return nil, 0, 0, errors.New("nil database or advanced WAL")
	}
	db.LockContentForRead()
	defer db.UnlockContentForRead()
	wal.mu.Lock()
	defer wal.mu.Unlock()

	if wal.closed {
		return nil, 0, 0, errors.New("advanced WAL is closed")
	}

	// A normal snapshot advances through the most recent COMMIT marker. A
	// metadata-only checkpoint may instead require its own later marker as the
	// feed boundary because DDL/catalog work has no row record to ship; return
	// the higher value so a freshly bootstrapped replica is never rejected as
	// "behind" the very snapshot it just received.
	watermark = uint64(wal.committedLSN)
	if boundary := uint64(wal.checkpointDataWatermark); boundary > watermark {
		watermark = boundary
	}
	epoch = wal.epoch

	data, err = SaveToBytes(db, watermark)
	if err != nil {
		return nil, 0, 0, err
	}

	return data, watermark, epoch, nil
}
