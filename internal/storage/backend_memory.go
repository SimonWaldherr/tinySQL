package storage

import "io"

// MemoryBackend is a no-op backend used by ModeMemory. All data lives
// exclusively in the DB's in-memory tenants map; the backend simply reports
// that tables don't exist on any backing store (so the DB never tries to
// load from disk). An optional snapshot is written at shutdown.
type MemoryBackend struct {
	savePath       string // optional final snapshot destination
	compactOnClose bool   // use compact blocks for a new file
	db             *DB    // back-pointer for Close-time save
}

// NewMemoryBackend creates a MemoryBackend. If savePath is non-empty, Close
// saves a final snapshot of a writable database to that path.
func NewMemoryBackend(savePath string) *MemoryBackend {
	return &MemoryBackend{savePath: savePath, compactOnClose: true}
}

func (m *MemoryBackend) setDB(db *DB) { m.db = db }

// LoadTable reports no durable table because memory mode has no backing store.
func (m *MemoryBackend) LoadTable(_, _ string) (*Table, error) { return nil, nil }

// SaveTable is a no-op because memory mode keeps rows in the owning DB.
func (m *MemoryBackend) SaveTable(_ string, _ *Table) error { return nil }

// DeleteTable is a no-op because memory mode has no durable table files.
func (m *MemoryBackend) DeleteTable(_, _ string) error { return nil }

// ListTableNames reports no durable table names in memory mode.
func (m *MemoryBackend) ListTableNames(_ string) ([]string, error) { return nil, nil }

// TableExists reports false because memory mode has no durable table files.
func (m *MemoryBackend) TableExists(_, _ string) bool { return false }

// Sync is a no-op because memory mode has no durable writes to flush.
func (m *MemoryBackend) Sync() error { return nil }

func (m *MemoryBackend) Close() error {
	db := m.db
	if m.savePath == "" || db == nil || db.IsReadOnly() {
		return nil
	}
	if err := rejectLiveWALCheckpointPath(db, m.savePath); err != nil {
		return err
	}
	// Writers already running finish before capture. Keep their row storage
	// stable until encoding ends, without cloning every row header.
	db.LockContentForRead()
	defer db.UnlockContentForRead()
	db.mu.RLock()
	dump, catalog := snapshotForCheckpointLocked(db, true)
	compact := m.compactOnClose || db.compactFileSnapshots
	db.mu.RUnlock()
	return writeSnapshotFile(m.savePath, func(w io.Writer) error {
		return encodeSnapshot(w, dump, catalog, compact, true, nil)
	})
}

func (m *MemoryBackend) Mode() StorageMode { return ModeMemory }

func (m *MemoryBackend) Stats() BackendStats {
	return BackendStats{Mode: ModeMemory}
}
