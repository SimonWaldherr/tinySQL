// Opening a database: allocating an empty one, and OpenDB's per-mode
// construction of the backend, write-ahead log and checkpoint that a storage
// mode implies. Also loading a GOB checkpoint and reading the watermark that
// says how far it reflects the log.
package storage

import (
	"bufio"
	"compress/gzip"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/storage/pager"
)

// NewDB creates a new empty database catalog with MVCC support.
// The database operates in ModeMemory (pure in-memory) by default.
// Use OpenDB for disk-backed or hybrid storage modes.
func NewDB() *DB {
	return &DB{
		tenants:           map[string]*tenantDB{},
		mvcc:              NewMVCCManager(),
		storageMode:       ModeMemory,
		extensions:        map[string]ExtensionInfo{},
		loadingExtensions: map[string]struct{}{},
	}
}

// newShadowDB returns the empty database a transaction snapshot is built in. It
// leaves out what copyRuntimeState replaces anyway (the MVCC manager) and what
// a snapshot rarely needs (the extension registries, created on first use):
// together they were a dozen allocations on every BEGIN.
func newShadowDB() *DB {
	return &DB{tenants: map[string]*tenantDB{}, storageMode: ModeMemory}
}

// applyEncryptionKey enables AES-256-GCM encryption at rest on backend when
// key is non-empty, validating its length immediately with a clear error —
// rather than letting a wrong-size key surface later as an opaque failure
// the first time SaveTable/LoadTable actually tries to use it.
func applyEncryptionKey(backend *DiskBackend, key []byte) error {
	if len(key) == 0 {
		return nil
	}
	enc, err := NewEncryptor(key)
	if err != nil {
		return fmt.Errorf("storage encryption: %w", err)
	}
	backend.SetEncryptor(enc)
	return nil
}

// OpenDB creates or opens a database with the specified storage configuration.
// For ModeMemory this is equivalent to NewDB (with optional save-on-close).
// For ModeDisk/ModeJSON/ModeHybrid/ModeIndex, tables are stored as individual
// files in the configured directory. For ModeWAL, the existing WAL mechanism is
// configured automatically.
func OpenDB(cfg StorageConfig) (*DB, error) {
	return openDB(cfg, 0)
}

// OpenPagedArtifactBuilder opens the private database that a streaming tile
// importer will validate and publish as an immutable artifact.
func OpenPagedArtifactBuilder(path string, maxMemoryBytes int64, pageSize int) (*DB, error) {
	if pageSize == 0 {
		pageSize = pager.DefaultPageSize
	}
	return openDB(StorageConfig{Mode: ModePagedIndex, Path: path, MaxMemoryBytes: maxMemoryBytes}, pageSize)
}

func openDB(cfg StorageConfig, artifactPageSize int) (*DB, error) {
	if cfg.CompactIntegerRows && cfg.Mode != ModePagedIndex {
		return nil, fmt.Errorf("CompactIntegerRows requires paged_index storage")
	}
	if len(cfg.EncryptionKey) != 0 {
		switch cfg.Mode {
		case ModeDisk, ModeJSON, ModeIndex, ModeHybrid:
		default:
			return nil, fmt.Errorf("EncryptionKey is unsupported in %s storage mode", cfg.Mode)
		}
	}
	// WAL open/recovery currently opens its log read-write and can truncate a
	// torn tail during recovery. Reject it rather than claiming that a
	// read-only open is safe while creating or modifying a WAL sidecar.
	if cfg.ReadOnly && (cfg.Mode == ModeWAL || cfg.Mode == ModeAdvancedWAL) {
		return nil, fmt.Errorf("read-only open is not supported for %s; use a checkpointed disk, index, hybrid, or json artifact", cfg.Mode)
	}
	// RowBlockFiles exists to lift the 8 GiB single-message limit and the
	// whole-table encode buffer. Where the layout cannot be used (an encrypted
	// file is one AEAD blob; JSON files are one document) that promise would be
	// broken silently, so refuse instead of ignoring the option. (Modes that
	// have no table files at all ignore it, as they ignore every file option.)
	if cfg.RowBlockFiles {
		switch {
		case cfg.Mode == ModeJSON:
			return nil, fmt.Errorf("RowBlockFiles is not supported with %s: JSON table files are one document; use ModeDisk, ModeHybrid or ModeIndex", cfg.Mode)
		case len(cfg.EncryptionKey) > 0 && (cfg.Mode == ModeDisk || cfg.Mode == ModeIndex || cfg.Mode == ModeHybrid):
			return nil, fmt.Errorf("RowBlockFiles is not supported together with EncryptionKey: an encrypted table file is one AEAD message and keeps the single-message size limit")
		}
	}
	// Persistent read-only modes must never turn a typo or missing artifact
	// into a newly created directory. NewDiskBackend normally creates its root
	// for import workflows, so validate before it is constructed.
	// The paged-index constructor already checks its directory before open.
	if cfg.ReadOnly && (cfg.Mode == ModeDisk || cfg.Mode == ModeJSON || cfg.Mode == ModeIndex || cfg.Mode == ModeHybrid) {
		info, err := os.Stat(cfg.Path)
		if err != nil {
			return nil, fmt.Errorf("read-only open requires an existing storage directory %q: %w", cfg.Path, err)
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("read-only open requires a storage directory, got %q", cfg.Path)
		}
	}
	// ModeSQLite's Path is a single database file, not a directory — a
	// read-only open must require that file to already exist instead.
	if cfg.ReadOnly && cfg.Mode == ModeSQLite {
		info, err := os.Stat(cfg.Path)
		if err != nil {
			return nil, fmt.Errorf("read-only open requires an existing sqlite file %q: %w", cfg.Path, err)
		}
		if info.IsDir() {
			return nil, fmt.Errorf("read-only open requires a sqlite database file, got a directory %q", cfg.Path)
		}
	}

	db := &DB{
		tenants:     map[string]*tenantDB{},
		mvcc:        NewMVCCManager(),
		storageMode: cfg.Mode,
		config:      &cfg,
	}

	switch cfg.Mode {
	case ModeMemory:
		mb := NewMemoryBackend(cfg.Path)
		mb.setDB(db)
		db.backend = mb
		// If a path is given, try loading an existing GOB file.
		if cfg.Path != "" {
			if loaded, err := loadGOBInto(db, cfg.Path); err != nil {
				return nil, fmt.Errorf("open memory db: %w", err)
			} else if loaded {
				// Update the back-pointer after loading
				mb.setDB(db)
			}
		}

	case ModeWAL:
		if cfg.Path == "" {
			return nil, fmt.Errorf("ModeWAL requires a Path")
		}
		// Load checkpoint if exists
		checkpointLoaded, err := loadGOBInto(db, cfg.Path)
		if err != nil {
			return nil, fmt.Errorf("open wal db: %w", err)
		}
		// Attach WAL
		walCfg := WALConfig{
			Path:               cfg.Path,
			CheckpointEvery:    cfg.CheckpointEvery,
			CheckpointInterval: cfg.CheckpointInterval,
			CheckpointMaxBytes: cfg.CheckpointMaxBytes,
			SyncMode:           cfg.WALSync,
		}
		wal, err := OpenWAL(db, walCfg)
		if err != nil {
			return nil, fmt.Errorf("open wal: %w", err)
		}
		wal.recovery.CheckpointLoaded = checkpointLoaded
		db.attachWAL(wal)
		db.recordRecovery(wal.recovery)

	case ModeAdvancedWAL:
		if cfg.Path == "" {
			return nil, fmt.Errorf("ModeAdvancedWAL requires a Path")
		}
		// CompressFiles only affects the periodic checkpoint snapshot's file
		// name, never the live WAL log itself: SaveToFile/loadGOBInto/
		// ReadCheckpointWatermark already gzip-compress transparently based
		// on a ".gz" suffix (the same convention DiskBackend.fileExt uses
		// for ModeDisk/ModeJSON), and a checkpoint is a whole snapshot
		// written once and read back whole — unlike the WAL log, which is
		// continuously appended to and must survive a crash mid-write, so
		// compressing it would require a materially riskier design (framing
		// a resumable gzip stream, handling a truncated block during
		// recovery without regressing the existing per-record checksum's
		// corruption detection). See wal_advanced.go's Checkpoint/Recover
		// for that log-vs-snapshot split.
		checkpointPath := cfg.Path + ".checkpoint"
		if cfg.CompressFiles {
			checkpointPath += ".gz"
		}
		checkpointLoaded, err := loadGOBInto(db, checkpointPath)
		if err != nil {
			return nil, fmt.Errorf("open advanced wal checkpoint: %w", err)
		}
		walCfg := AdvancedWALConfig{
			Path:               cfg.Path,
			CheckpointPath:     checkpointPath,
			CheckpointEvery:    cfg.CheckpointEvery,
			CheckpointInterval: cfg.CheckpointInterval,
			CheckpointMaxBytes: cfg.CheckpointMaxBytes,
			BufferSize:         64 * 1024,
			SyncMode:           cfg.WALSync,
		}
		wal, err := OpenAdvancedWAL(walCfg)
		if err != nil {
			return nil, fmt.Errorf("open advanced wal: %w", err)
		}
		// Recover pending WAL operations
		recovered, err := wal.Recover(db)
		if err != nil {
			_ = wal.Close()
			return nil, fmt.Errorf("recover advanced wal: %w", err)
		}
		db.AttachAdvancedWAL(wal)
		db.recordRecovery(RecoveryStatus{
			Mode:                ModeAdvancedWAL,
			Path:                cfg.Path,
			CheckpointLoaded:    checkpointLoaded,
			RecoveredOperations: recovered,
			RecoveredAt:         time.Now(),
		})

	case ModeDisk:
		if cfg.Path == "" {
			return nil, fmt.Errorf("ModeDisk requires a Path")
		}
		backend, err := NewDiskBackend(cfg.Path, cfg.CompressFiles)
		if err != nil {
			return nil, fmt.Errorf("open disk db: %w", err)
		}
		if err := applyEncryptionKey(backend, cfg.EncryptionKey); err != nil {
			return nil, err
		}
		backend.SetReadOnly(cfg.ReadOnly)
		backend.SetSkipSearchIndexPersistence(cfg.SkipSearchIndexPersistence)
		backend.SetRowBlockFiles(cfg.RowBlockFiles)
		db.backend = backend

	case ModeJSON:
		if cfg.Path == "" {
			return nil, fmt.Errorf("ModeJSON requires a Path")
		}
		backend, err := NewJSONBackend(cfg.Path, cfg.CompressFiles)
		if err != nil {
			return nil, fmt.Errorf("open json db: %w", err)
		}
		if err := applyEncryptionKey(backend, cfg.EncryptionKey); err != nil {
			return nil, err
		}
		backend.SetReadOnly(cfg.ReadOnly)
		backend.SetSkipSearchIndexPersistence(cfg.SkipSearchIndexPersistence)
		db.backend = backend

	case ModeIndex:
		if cfg.Path == "" {
			return nil, fmt.Errorf("ModeIndex requires a Path")
		}
		mem := cfg.MaxMemoryBytes
		if mem <= 0 {
			mem = 64 * 1024 * 1024 // 64 MB
		}
		backend, err := NewHybridBackend(cfg.Path, mem, cfg.CompressFiles, ModeIndex)
		if err != nil {
			return nil, fmt.Errorf("open index db: %w", err)
		}
		if err := applyEncryptionKey(backend.Disk(), cfg.EncryptionKey); err != nil {
			return nil, err
		}
		backend.SetReadOnly(cfg.ReadOnly)
		backend.SetSkipSearchIndexPersistence(cfg.SkipSearchIndexPersistence)
		backend.SetRowBlockFiles(cfg.RowBlockFiles)
		db.backend = backend

	case ModeHybrid:
		if cfg.Path == "" {
			return nil, fmt.Errorf("ModeHybrid requires a Path")
		}
		mem := cfg.MaxMemoryBytes
		if mem <= 0 {
			mem = 256 * 1024 * 1024 // 256 MB
		}
		backend, err := NewHybridBackend(cfg.Path, mem, cfg.CompressFiles, ModeHybrid)
		if err != nil {
			return nil, fmt.Errorf("open hybrid db: %w", err)
		}
		if err := applyEncryptionKey(backend.Disk(), cfg.EncryptionKey); err != nil {
			return nil, err
		}
		backend.SetReadOnly(cfg.ReadOnly)
		backend.SetSkipSearchIndexPersistence(cfg.SkipSearchIndexPersistence)
		backend.SetRowBlockFiles(cfg.RowBlockFiles)
		db.backend = backend

	case ModePagedIndex:
		if cfg.Path == "" {
			return nil, fmt.Errorf("ModePagedIndex requires a Path")
		}
		backend, err := newPagedIndexBackend(cfg, artifactPageSize)
		if err != nil {
			return nil, fmt.Errorf("open paged index db: %w", err)
		}
		db.backend = backend

	case ModeSQLite:
		if cfg.Path == "" {
			return nil, fmt.Errorf("ModeSQLite requires a Path")
		}
		backend, err := NewSQLiteBackend(cfg.Path)
		if err != nil {
			return nil, fmt.Errorf("open sqlite db: %w", err)
		}
		backend.SetReadOnly(cfg.ReadOnly)
		db.backend = backend

	default:
		return nil, fmt.Errorf("unsupported storage mode: %v", cfg.Mode)
	}

	// The backend owns its cipher now. The retained configuration needs no
	// reference to the caller's raw key bytes.
	cfg.EncryptionKey = nil
	if err := db.loadBackendCatalog(); err != nil {
		return nil, err
	}

	if cfg.ReadOnly {
		db.SetReadOnly(true)
	}

	return db, nil
}

// loadGOBInto loads a GOB checkpoint file into an existing DB. It returns
// true if data was actually loaded (file existed and was non-empty).
func loadGOBInto(db *DB, filename string) (bool, error) {
	f, err := os.Open(filename)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer func() { _ = f.Close() }()

	var dump []diskTable
	var r io.Reader = bufio.NewReader(f)
	if strings.HasSuffix(strings.ToLower(filename), ".gz") {
		gr, gzErr := gzip.NewReader(r)
		if gzErr != nil {
			return false, gzErr
		}
		defer func() { _ = gr.Close() }()
		r = gr
	}
	dec := gob.NewDecoder(r)
	if err := dec.Decode(&dump); err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return false, err
	}
	loadedCatalog := false
	var dc diskCatalog
	if err := dec.Decode(&dc); err == nil {
		loadedCatalog = true
	} else if !errors.Is(err, io.EOF) {
		return false, err
	}
	if err := finishCompressedRead(r); err != nil {
		return false, fmt.Errorf("verify compressed checkpoint %s: %w", filename, err)
	}
	for _, dt := range dump {
		_ = db.Put(dt.Tenant, diskToTableOwned(dt))
	}
	if loadedCatalog {
		db.setCatalog(diskToCatalog(dc))
	}
	return len(dump) > 0 || loadedCatalog, nil
}

// ReadCheckpointWatermark reads the trailing uint64 a checkpoint file may
// carry after its table dump and catalog (see SaveToFile's extra
// parameter) — the LSN/Seq up to which that checkpoint already reflects
// every operation, used by AdvancedWAL/WALManager to skip re-applying
// already-checkpointed WAL records on recovery (see each Checkpoint/Recover
// pair). Returns 0 with no error if the file doesn't exist, is empty, or
// simply predates this watermark (an older checkpoint format) — all of
// which mean "nothing to skip," the safe default.
func ReadCheckpointWatermark(filename string) (uint64, error) {
	f, err := os.Open(filename)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	defer func() { _ = f.Close() }()

	var r io.Reader = bufio.NewReader(f)
	if strings.HasSuffix(strings.ToLower(filename), ".gz") {
		gr, gzErr := gzip.NewReader(r)
		if gzErr != nil {
			return 0, gzErr
		}
		defer func() { _ = gr.Close() }()
		r = gr
	}
	dec := gob.NewDecoder(r)
	var dump []diskTable
	if err := dec.Decode(&dump); err != nil {
		return 0, finishCompressedRead(r) // unreadable snapshot: nothing to skip
	}
	var dc diskCatalog
	if err := dec.Decode(&dc); err != nil {
		return 0, finishCompressedRead(r) // legacy checkpoint without a catalog
	}
	var watermark uint64
	if err := dec.Decode(&watermark); err != nil {
		return 0, finishCompressedRead(r) // legacy checkpoint without a watermark
	}
	if err := finishCompressedRead(r); err != nil {
		return 0, err
	}
	return watermark, nil
}

// ReadCheckpointEpoch reads the WAL epoch identifier a checkpoint file may
// carry right after its table dump, catalog, and watermark (see SaveToFile's
// extra parameter and AdvancedWAL.Checkpoint, which writes watermark then
// epoch, in that order) -- see AdvancedWAL.epoch's doc comment for what the
// epoch identifies. Returns 0 with no error if the file doesn't exist, is
// empty, or simply predates the epoch field (an older checkpoint, or one
// written before this feature existed) -- all of which mean "no epoch
// recorded," the reserved sentinel OpenAdvancedWAL treats as "nothing to
// compare against, do not manufacture epoch churn for a plain restart."
func ReadCheckpointEpoch(filename string) (uint64, error) {
	f, err := os.Open(filename)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	defer func() { _ = f.Close() }()

	var r io.Reader = bufio.NewReader(f)
	if strings.HasSuffix(strings.ToLower(filename), ".gz") {
		gr, gzErr := gzip.NewReader(r)
		if gzErr != nil {
			return 0, gzErr
		}
		defer func() { _ = gr.Close() }()
		r = gr
	}
	dec := gob.NewDecoder(r)
	var dump []diskTable
	if err := dec.Decode(&dump); err != nil {
		return 0, finishCompressedRead(r) // unreadable snapshot: nothing to skip
	}
	var dc diskCatalog
	if err := dec.Decode(&dc); err != nil {
		return 0, finishCompressedRead(r) // legacy checkpoint without a catalog
	}
	var watermark uint64
	if err := dec.Decode(&watermark); err != nil {
		return 0, finishCompressedRead(r) // legacy checkpoint without a watermark
	}
	var epoch uint64
	if err := dec.Decode(&epoch); err != nil {
		return 0, finishCompressedRead(r) // legacy checkpoint without an epoch
	}
	if err := finishCompressedRead(r); err != nil {
		return 0, err
	}
	return epoch, nil
}

// ReadCheckpointDataWatermark returns the feed-resume boundary a checkpoint
// snapshot contains. AdvancedWAL writes it after the recovery marker and epoch
// (see AdvancedWAL.Checkpoint). For ordinary row work this is the highest
// committed INSERT/UPDATE/DELETE LSN, deliberately separate from the later
// checkpoint marker because feed clients resume at operation LSNs. For a
// metadata-only checkpoint it is the marker itself, forcing an older replica
// to bootstrap rather than miss unrepresentable DDL/catalog state. Older
// checkpoints have no fourth trailing field and return zero; OpenAdvancedWAL
// then falls back conservatively to the marker.
func ReadCheckpointDataWatermark(filename string) (uint64, error) {
	watermark, _, err := readCheckpointDataWatermark(filename)
	return watermark, err
}

// readCheckpointDataWatermark is ReadCheckpointDataWatermark's internal form
// that distinguishes a legitimate zero (an empty database checkpoint) from a
// legacy checkpoint that simply has no trailing field. OpenAdvancedWAL needs
// that distinction to decide whether its conservative marker fallback is
// necessary; the exported read API retains the compact (uint64, error) shape.
func readCheckpointDataWatermark(filename string) (uint64, bool, error) {
	f, err := os.Open(filename)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	defer func() { _ = f.Close() }()

	var r io.Reader = bufio.NewReader(f)
	if strings.HasSuffix(strings.ToLower(filename), ".gz") {
		gr, gzErr := gzip.NewReader(r)
		if gzErr != nil {
			return 0, false, gzErr
		}
		defer func() { _ = gr.Close() }()
		r = gr
	}
	dec := gob.NewDecoder(r)
	var dump []diskTable
	if err := dec.Decode(&dump); err != nil {
		return 0, false, finishCompressedRead(r)
	}
	var dc diskCatalog
	if err := dec.Decode(&dc); err != nil {
		return 0, false, finishCompressedRead(r)
	}
	var marker uint64
	if err := dec.Decode(&marker); err != nil {
		return 0, false, finishCompressedRead(r)
	}
	var epoch uint64
	if err := dec.Decode(&epoch); err != nil {
		return 0, false, finishCompressedRead(r)
	}
	var dataWatermark uint64
	if err := dec.Decode(&dataWatermark); err != nil {
		return 0, false, finishCompressedRead(r)
	}
	if err := finishCompressedRead(r); err != nil {
		return 0, false, err
	}
	return dataWatermark, true, nil
}
