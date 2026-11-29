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
// snapshot itself, via the same temp-file-then-rename step, rather than a
// separate file whose write could complete independently of this one and
// leave the two inconsistent after a crash. Existing callers that pass no
// extra values are unaffected; the file format is unchanged for them.
func SaveToFile(db *DB, filename string, extra ...any) error {
	// Checked (and must be checked) before this function's own db.mu.RLock
	// below: db.WAL()/db.AdvancedWAL() take that same RLock themselves, and a
	// second RLock from the same call stack while a writer is queued in
	// between is a real Go RWMutex deadlock, not just a style preference.
	if len(extra) == 0 {
		if err := rejectLiveWALCheckpointPath(db, filename); err != nil {
			return err
		}
	}

	if err := os.MkdirAll(filepath.Dir(filename), 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	dump, catalog := snapshotForCheckpoint(db)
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
	enc := gob.NewEncoder(w)
	if err := enc.Encode(dump); err != nil {
		return fail(err)
	}
	if err := enc.Encode(catalog); err != nil {
		return fail(err)
	}
	for _, v := range extra {
		if err := enc.Encode(v); err != nil {
			return fail(err)
		}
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
	f, err := os.Open(filename)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return NewDB(), nil
		}
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var dump []diskTable
	var r io.Reader = bufio.NewReaderSize(f, serializationBufferSize)
	if strings.HasSuffix(strings.ToLower(filename), ".gz") {
		gr, gzErr := gzip.NewReader(r)
		if gzErr != nil {
			return nil, gzErr
		}
		defer func() { _ = gr.Close() }()
		r = gr
	}
	dec := gob.NewDecoder(r)
	if err := dec.Decode(&dump); err != nil {
		if errors.Is(err, io.EOF) {
			return NewDB(), nil
		}
		return nil, err
	}
	var dc diskCatalog
	catalogErr := dec.Decode(&dc)
	if catalogErr != nil && !errors.Is(catalogErr, io.EOF) {
		return nil, catalogErr
	}
	if err := finishCompressedRead(r); err != nil {
		return nil, fmt.Errorf("verify compressed checkpoint %s: %w", filename, err)
	}
	db := NewDB()
	for _, dt := range dump {
		_ = db.Put(dt.Tenant, diskToTableOwned(dt))
	}
	if catalogErr == nil {
		db.setCatalog(diskToCatalog(dc))
	}
	if filename != "" {
		cfg := WALConfig{Path: filename}
		wal, err := OpenWAL(db, cfg)
		if err != nil {
			return nil, err
		}
		db.attachWAL(wal)
	}
	return db, nil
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
	bw := bufio.NewWriterSize(w, serializationBufferSize)
	enc := gob.NewEncoder(bw)
	if err := enc.Encode(dump); err != nil {
		return err
	}
	if err := enc.Encode(catalog); err != nil {
		return err
	}
	for _, v := range extra {
		if err := enc.Encode(v); err != nil {
			return err
		}
	}
	return bw.Flush()
}

// snapshotForCheckpoint copies the complete serializable state while holding
// the database read lock. Encoding, compression and file I/O then operate on
// that detached image, so a slow backup destination does not stall writers.
func snapshotForCheckpoint(db *DB) ([]diskTable, diskCatalog) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	var totalTables int
	for _, tdb := range db.tenants {
		totalTables += len(tdb.tables)
	}
	dump := make([]diskTable, 0, totalTables)
	for tn, tdb := range db.tenants {
		for _, t := range tdb.tables {
			dump = append(dump, tableToDisk(tn, t))
		}
	}
	return dump, catalogToDisk(db.Catalog())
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
	dec := gob.NewDecoder(bufio.NewReaderSize(r, serializationBufferSize))
	var dump []diskTable
	if err := dec.Decode(&dump); err != nil {
		if errors.Is(err, io.EOF) {
			return NewDB(), nil
		}
		return nil, err
	}
	db := NewDB()
	for _, dt := range dump {
		_ = db.Put(dt.Tenant, diskToTableOwned(dt))
	}
	var dc diskCatalog
	if err := dec.Decode(&dc); err == nil {
		db.setCatalog(diskToCatalog(dc))
	} else if !errors.Is(err, io.EOF) {
		return nil, err
	}
	for _, v := range extra {
		if err := dec.Decode(v); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
	}
	return db, nil
}

// SaveToBytes serializes the database snapshot to a byte slice. extra is
// passed through to SaveToWriter unchanged.
func SaveToBytes(db *DB, extra ...any) ([]byte, error) {
	var buf bytes.Buffer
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
