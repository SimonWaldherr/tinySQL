// Reading and writing a whole-database snapshot: to a file, a writer, or a byte
// slice. The file variant writes to a temporary file and renames it, so a crash
// during a save leaves the previous snapshot intact rather than a half-written
// one.
package storage

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
)

// ErrSaveToFileWouldBypassWALWatermark is returned by SaveToFile when
// filename is the checkpoint path of a WALManager or AdvancedWAL currently
// attached to db and the call carries no watermark (see rejectLiveWALPath).
var ErrSaveToFileWouldBypassWALWatermark = errors.New("tinysql: SaveToFile would overwrite a live WAL-mode database's own checkpoint file without a watermark; use WALManager.Checkpoint/AdvancedWAL.Checkpoint (or DB.Close) instead")

// serializationBufferSize amortizes writes for GOB snapshots and WAL records
// without making the transient buffer significant next to table data.
const serializationBufferSize = 64 << 10

// SaveToFile writes a snapshot of the database to a file. If the filename
// ends with .gz, the snapshot is gzip-compressed to reduce size.
//
// The snapshot is written atomically: data goes to a temporary file in the
// same directory, is fsynced, and is then renamed over the target. A crash
// mid-checkpoint therefore never corrupts or truncates the previous snapshot.
// SaveToFile writes an atomic snapshot of db (every table plus the catalog)
// to filename, then gob-encodes each value in extra, in order, immediately
// after — letting a caller persist small auxiliary state (e.g. a WAL
// checkpoint's last-applied LSN/Seq watermark, see
// AdvancedWAL.Checkpoint/WALManager.Checkpoint) atomically with the
// snapshot itself, via the same temp-file-then-rename step. File saves keep
// the compact encoding when the database was opened from a compact snapshot.
func SaveToFile(db *DB, filename string, extra ...any) error {
	return saveSnapshotFile(db, filename, false, extra...)
}

// SaveCompactToFile exports a resident database in compact GOB blocks.
func SaveCompactToFile(db *DB, filename string) error {
	return saveSnapshotFile(db, filename, true)
}

func saveSnapshotFile(db *DB, filename string, explicitCompact bool, extra ...any) error {
	// Checked (and must be checked) before this function's own db.mu.RLock
	// below: db.WAL()/db.AdvancedWAL() take that same RLock themselves, and a
	// second RLock from the same call stack while a writer is queued in
	// between is a real Go RWMutex deadlock, not just a style preference.
	if len(extra) == 0 {
		if err := rejectLiveWALCheckpointPath(db, filename); err != nil {
			return err
		}
	}

	dump, catalog, compact, err := func() ([]diskTable, diskCatalog, bool, error) {
		if explicitCompact {
			db.LockContentForRead()
			defer db.UnlockContentForRead()
		}
		db.mu.RLock()
		defer db.mu.RUnlock()
		// Only these modes keep every table in the tenant directory.
		mode := db.storageMode
		resident := mode == ModeMemory || mode == ModeWAL || mode == ModeAdvancedWAL
		if explicitCompact && !resident {
			return nil, diskCatalog{}, false, fmt.Errorf("compact snapshot export requires memory, wal, or advanced_wal storage, got %s", mode)
		}
		dump, catalog := snapshotForCheckpointLocked(db, false)
		return dump, catalog, resident && (explicitCompact || db.compactFileSnapshots), nil
	}()
	if err != nil {
		return err
	}
	return writeSnapshotFile(filename, func(w io.Writer) error {
		return encodeSnapshot(w, dump, catalog, compact, false, extra)
	})
}

func writeSnapshotFile(filename string, encode func(io.Writer) error) error {
	if err := os.MkdirAll(filepath.Dir(filename), 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	// A unique temporary name, not a fixed "<filename>.tmp". Two saves of the
	// same database can overlap — driver autosave on one connection while
	// another checkpoints, or two goroutines calling Sync — and a shared
	// temporary meant they wrote into the same file and then raced to rename it,
	// so the promoted snapshot could be one save's header over another's body.
	f, err := os.CreateTemp(filepath.Dir(filename), filepath.Base(filename)+".tmp*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	fail := func(err error) error {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}

	bw := borrowDiskWriter(f)
	defer releaseDiskWriter(bw)
	var w io.Writer = bw
	// Enable gzip compression based on file extension.
	var gz *gzip.Writer
	if strings.HasSuffix(strings.ToLower(filename), ".gz") {
		gz = borrowDiskGzipWriter(w)
		defer releaseDiskGzipWriter(gz)
		w = gz
	}
	if err := encode(w); err != nil {
		return fail(err)
	}
	if gz != nil {
		if err := gz.Close(); err != nil {
			return fail(err)
		}
	}
	if err := bw.Flush(); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, filename); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	// Make the rename durable across power loss (no-op on Windows).
	return syncDir(filepath.Dir(filename))
}

// LoadFromFile loads a database snapshot from a file. It auto-detects gzip
// compression based on the .gz suffix and attaches a WAL if a path is given.
func LoadFromFile(filename string) (*DB, error) {
	var checkpoint checkpointMetadata
	snapshot, err := readSnapshotFile(filename, &checkpoint)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return NewDB(), nil
		}
		return nil, err
	}
	db := NewDB()
	if err := snapshot.restore(db); err != nil {
		return nil, err
	}
	if snapshot.present && filename != "" {
		cfg := WALConfig{Path: filename}
		wal, err := openWAL(db, cfg, &checkpoint.watermark)
		if err != nil {
			return nil, err
		}
		db.attachWAL(wal)
	}
	return db, nil
}

// LoadFromFileReadOnly loads a snapshot and replays its basic WAL without
// opening the database for writes or changing either file.
func LoadFromFileReadOnly(filename string) (*DB, error) {
	var checkpoint checkpointMetadata
	snapshot, err := readSnapshotFile(filename, &checkpoint)
	if err != nil {
		return nil, err
	}
	db := NewDB()
	if err := snapshot.restore(db); err != nil {
		return nil, err
	}
	if snapshot.present {
		if _, _, _, _, err := replayWAL(db, walPathForCheckpoint(filename), checkpoint.watermark, false); err != nil {
			return nil, err
		}
	}
	db.SetReadOnly(true)
	return db, nil
}

func readSnapshotFile(filename string, checkpoint *checkpointMetadata) (gobSnapshot, error) {
	var snapshot gobSnapshot
	err := withSnapshotFile(filename, func(r io.Reader) (err error) {
		snapshot, err = readSnapshot(r, nil, checkpoint)
		return err
	})
	return snapshot, err
}

// withSnapshotFile keeps gzip trailer verification in one place. The
// callback reads the decompressed snapshot, including any trailing fields.
func withSnapshotFile(filename string, read func(io.Reader) error) error {
	f, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	br := borrowDiskReader(f)
	defer releaseDiskReader(br)
	var r io.Reader = br
	var archive *gzip.Reader
	if strings.HasSuffix(strings.ToLower(filename), ".gz") {
		gr, err := borrowDiskGzipReader(br)
		if err != nil {
			return err
		}
		defer releaseDiskGzipReader(gr)
		archive = &gr.Reader
		// GOB's format probe needs a buffered reader over the decoded data.
		decoded := borrowDiskReader(archive)
		defer releaseDiskReader(decoded)
		r = decoded
	}
	if err := read(r); err != nil {
		return err
	}
	if archive != nil {
		if err := finishCompressedRead(archive); err != nil {
			return fmt.Errorf("verify compressed checkpoint %s: %w", filename, err)
		}
	}
	return nil
}

// SaveToWriter writes a snapshot of the database to an arbitrary writer.
// It does not attach or alter WAL configuration.
//
// Like SaveToFile, it gob-encodes each value in extra, in order, immediately
// after the table dump and catalog — letting a caller carry small auxiliary
// state (e.g. a replication watermark LSN, see SnapshotWithWatermark)
// alongside the snapshot in the same encoded stream. Existing callers that
// pass no extra values are unaffected; the encoded format for them is
// unchanged.
func SaveToWriter(db *DB, w io.Writer, extra ...any) error {
	dump, catalog := snapshotForCheckpoint(db)
	// A byte snapshot already has a growable destination.
	if _, ok := w.(*bytes.Buffer); ok {
		return encodeSnapshot(w, dump, catalog, false, false, extra)
	}
	// Preserve NewWriterSize's behavior for an existing large buffer,
	// including flushing it on success. Never return a caller's writer to the pool.
	bw, ok := w.(*bufio.Writer)
	if !ok || bw.Size() < serializationBufferSize {
		bw = borrowDiskWriter(w)
		defer releaseDiskWriter(bw)
	}
	if err := encodeSnapshot(bw, dump, catalog, false, false, extra); err != nil {
		return err
	}
	return bw.Flush()
}

func encodeSnapshot(w io.Writer, dump []diskTable, catalog diskCatalog, compact, borrowedRows bool, extra []any) error {
	if compact {
		if _, err := io.WriteString(w, compactSnapshotMagic); err != nil {
			return err
		}
	}
	enc := gob.NewEncoder(w)
	if compact {
		if err := writeCompactSnapshotTables(enc, dump, borrowedRows); err != nil {
			return err
		}
	} else {
		if borrowedRows {
			for i := range dump {
				table := &dump[i]
				if hasDiskJSONColumns(table.Cols) {
					table.Rows = snapshotJSONRows(table.Cols, table.Rows)
				}
			}
		}
		if err := enc.Encode(dump); err != nil {
			return err
		}
	}
	if err := enc.Encode(catalog); err != nil {
		return err
	}
	for _, v := range extra {
		if err := enc.Encode(v); err != nil {
			return err
		}
	}
	return nil
}

// snapshotForCheckpoint captures the table directory under db.mu. The
// serializer uses its own row headers and normalized JSON values, then
// encodes and writes without holding the directory lock.
func snapshotForCheckpoint(db *DB) ([]diskTable, diskCatalog) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return snapshotForCheckpointLocked(db, false)
}

// borrowedRows requires the content lock to remain held until encoding has
// finished. The encoder normalizes JSON without changing the table's rows.
func snapshotForCheckpointLocked(db *DB, borrowedRows bool) ([]diskTable, diskCatalog) {
	var totalTables int
	for _, tdb := range db.tenants {
		totalTables += len(tdb.tables)
	}
	dump := make([]diskTable, 0, totalTables)
	for tn, tdb := range db.tenants {
		for _, t := range tdb.tables {
			table := tableToDiskMetadata(tn, t, true, true)
			detachDiskColumnReferences(table.Cols)
			if borrowedRows {
				table.Rows = t.Rows
			} else if hasDiskJSONColumns(table.Cols) {
				table.Rows = snapshotJSONRows(table.Cols, t.Rows)
			} else {
				// Stored rows are immutable. Copy the row headers so later
				// statements can replace rows while this image is encoded.
				table.Rows = slices.Clone(t.Rows)
			}
			dump = append(dump, table)
		}
	}
	return dump, catalogToDisk(db.Catalog())
}

func detachDiskColumnReferences(cols []diskColumn) {
	for i := range cols {
		// RENAME COLUMN can rewrite a foreign key on another table in place.
		if key := cols[i].ForeignKey; key != nil {
			ref := *key
			cols[i].ForeignKey = &ref
		}
		cols[i].DefaultValue = cloneCell(cols[i].DefaultValue)
	}
}

// LoadFromReader loads a database snapshot from an arbitrary reader.
// The returned DB has no WAL attached.
//
// extra mirrors SaveToWriter's extra parameter: each element must be a
// pointer, and is decoded in order from whatever trailing values follow the
// table dump and catalog in the stream (see SaveToWriter). If the stream has
// fewer trailing values than len(extra) — e.g. it was written by an older
// caller that passed no extra values — decoding stops at the first EOF and
// any remaining pointers in extra are left untouched, matching
// ReadCheckpointWatermark's "predates this field: nothing to fill in"
// behavior rather than erroring.
func LoadFromReader(r io.Reader, extra ...any) (*DB, error) {
	// snapshotDecoder needs one byte of lookahead to recognize compact
	// snapshots. Files already have a pooled reader. Reuse one for pipes too.
	if _, ok := r.(io.ByteScanner); !ok {
		br := borrowDiskReader(r)
		defer releaseDiskReader(br)
		r = br
	}
	snapshot, err := readSnapshot(r, extra, nil)
	if err != nil {
		return nil, err
	}
	db := NewDB()
	if err := snapshot.restore(db); err != nil {
		return nil, err
	}
	return db, nil
}

type gobSnapshot struct {
	tables  []diskTable
	catalog *diskCatalog
	present bool
	compact bool
}

func (s gobSnapshot) restore(db *DB) error {
	db.compactFileSnapshots = s.compact
	for _, dt := range s.tables {
		if err := db.Put(dt.Tenant, diskToTableOwned(dt)); err != nil {
			return fmt.Errorf("restore snapshot: %w", err)
		}
	}
	if s.catalog != nil {
		db.setCatalog(diskToCatalog(*s.catalog))
	}
	return nil
}

func readSnapshot(r io.Reader, extra []any, checkpoint *checkpointMetadata) (gobSnapshot, error) {
	dec, compact, err := snapshotDecoder(r)
	if err != nil {
		return gobSnapshot{}, err
	}
	tables, err := readSnapshotTables(dec, compact, false)
	if err != nil {
		if !compact && errors.Is(err, io.EOF) {
			return gobSnapshot{}, nil
		}
		return gobSnapshot{}, err
	}
	image := gobSnapshot{tables: tables, present: true, compact: compact}
	var dc diskCatalog
	if err := dec.Decode(&dc); err == nil {
		image.catalog = &dc
		if checkpoint != nil {
			*checkpoint = decodeCheckpointMetadata(dec)
		}
	} else if compact || !errors.Is(err, io.EOF) {
		return gobSnapshot{}, err
	}
	for _, v := range extra {
		if err := dec.Decode(v); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return gobSnapshot{}, err
		}
	}
	return image, nil
}

type checkpointMetadata struct {
	watermark        uint64
	epoch            uint64
	dataWatermark    uint64
	hasDataWatermark bool
}

func decodeCheckpointMetadata(dec *gob.Decoder) checkpointMetadata {
	var m checkpointMetadata
	m.hasDataWatermark = decodeCheckpointFields(dec, &m.watermark, &m.epoch, &m.dataWatermark) == 3
	return m
}

// readCheckpointMetadata is for a WAL opened without loading its snapshot in
// the same call. Read all three optional fields from one pass over the file.
func readCheckpointMetadata(filename string) (checkpointMetadata, error) {
	var m checkpointMetadata
	count, err := readCheckpointFields(filename, &m.watermark, &m.epoch, &m.dataWatermark)
	m.hasDataWatermark = count == 3
	return m, err
}

// readCheckpointFields tolerates legacy snapshots with missing extra fields.
// The main loader validates the table and catalog before recovery uses these.
func readCheckpointFields(filename string, fields ...any) (int, error) {
	count := 0
	err := withSnapshotFile(filename, func(r io.Reader) error {
		dec, compact, err := snapshotDecoder(r)
		if err != nil {
			if compact {
				return err
			}
			return nil
		}
		if _, err := readSnapshotTables(dec, compact, true); err != nil {
			if compact {
				return err
			}
			return nil
		}
		var catalog diskCatalog
		if err := dec.Decode(&catalog); err != nil {
			if compact {
				return err
			}
			return nil
		}
		count = decodeCheckpointFields(dec, fields...)
		return nil
	})
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	return count, err
}

func decodeCheckpointFields(dec *gob.Decoder, fields ...any) int {
	for i, field := range fields {
		if err := dec.Decode(field); err != nil {
			return i
		}
	}
	return len(fields)
}

// SaveToBytes serializes the database snapshot to a byte slice. extra is
// passed through to SaveToWriter unchanged.
func SaveToBytes(db *DB, extra ...any) ([]byte, error) {
	var buf bytes.Buffer
	// Reserve space for the GOB type descriptions before writing the rows.
	buf.Grow(4096)
	if err := SaveToWriter(db, &buf, extra...); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// LoadFromBytes loads a database from a byte slice. extra is passed through
// to LoadFromReader unchanged.
func LoadFromBytes(b []byte, extra ...any) (*DB, error) {
	return LoadFromReader(bytes.NewReader(b), extra...)
}

// rejectLiveWALCheckpointPath refuses a zero-extra SaveToFile call whose
// filename is the checkpoint path of a WALManager or AdvancedWAL currently
// attached to db.
//
// Both WALManager.Checkpoint (wal_manager.go) and AdvancedWAL.Checkpoint
// (wal_advanced.go) call SaveToFile at exactly that path, but always with at
// least one extra value: their watermark, which a later open reads back via
// ReadCheckpointWatermark/readCheckpointDataWatermark to skip WAL records the
// snapshot already contains. A caller that reaches this same path directly
// through the public SaveToFile/SaveToFile-backed API (the exported
// tinysql.SaveToFile, or the tinysql REPL's ".save FILE") writes a snapshot
// with no watermark and leaves the live WAL file untouched -- no crash
// required, since a perfectly clean restart after such a save replays every
// WAL record already covered by the snapshot a second time and duplicates
// every row committed since the last real checkpoint. The zero-extra
// condition is what distinguishes that external call from Checkpoint's own,
// internal one.
func rejectLiveWALCheckpointPath(db *DB, filename string) error {
	if filename == "" {
		return nil
	}
	if wal := db.WAL(); wal != nil && samePath(filename, wal.checkpointPath) {
		return fmt.Errorf("%w: %q", ErrSaveToFileWouldBypassWALWatermark, filename)
	}
	if aw := db.AdvancedWAL(); aw != nil && samePath(filename, aw.checkpointPath) {
		return fmt.Errorf("%w: %q", ErrSaveToFileWouldBypassWALWatermark, filename)
	}
	return nil
}

// samePath reports whether a and b name the same file, without resolving
// symlinks: good enough to catch the direct "same path string, maybe
// relative vs. absolute, maybe different case on Windows" case this guards
// against, without the cost or platform variance of a device+inode stat.
func samePath(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	absA, errA := filepath.Abs(a)
	absB, errB := filepath.Abs(b)
	if errA != nil || errB != nil {
		absA, absB = a, b
	}
	absA, absB = filepath.Clean(absA), filepath.Clean(absB)
	if runtime.GOOS == "windows" {
		return strings.EqualFold(absA, absB)
	}
	return absA == absB
}
