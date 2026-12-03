//go:build !js && !wasm && !baremetal

package importer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func cloneArtifactOptions(in *MBTilesArtifactOptions) (*MBTilesArtifactOptions, error) {
	out := *in
	provenance, err := cloneArtifactProvenance(in.Provenance)
	if err != nil {
		return nil, err
	}
	out.Provenance = provenance
	return &out, nil
}

func cloneArtifactProvenance(in map[string]any) (map[string]any, error) {
	if len(in) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(in)
	if err != nil {
		return nil, fmt.Errorf("encode provenance as JSON: %w", err)
	}
	var out map[string]any
	if err := json.Unmarshal(encoded, &out); err != nil {
		return nil, fmt.Errorf("decode provenance as JSON: %w", err)
	}
	return out, nil
}

// defaultArtifactMaxMemoryBytes bounds how much memory an artifact import or
// open holds if the caller leaves MaxMemoryBytes unset.
const defaultArtifactMaxMemoryBytes = 64 << 20

// applyArtifactOptionDefaults fills in the batching/memory/progress-interval
// defaults shared by ImportMBTilesArtifact and ImportTileArtifact. Schema
// defaulting is deliberately left to each caller, since the two disagree on
// what an empty Schema means.
func applyArtifactOptionDefaults(opts *MBTilesArtifactOptions) {
	if opts.BatchSize <= 0 {
		opts.BatchSize = 1000
	}
	if opts.MaxMemoryBytes <= 0 {
		opts.MaxMemoryBytes = defaultArtifactMaxMemoryBytes
	}
	if opts.ProgressEvery <= 0 {
		opts.ProgressEvery = 250 * time.Millisecond
	}
}

// checkArtifactResourceBudget returns an error if the estimated memory or
// disk requirement for an import of the given kind (e.g. "MBTiles import",
// "tile stream import") exceeds opts' configured limits.
func checkArtifactResourceBudget(estimate MBTilesResourceEstimate, opts *MBTilesArtifactOptions, kind string) error {
	if estimate.EstimatedMemory > opts.MaxMemoryBytes {
		return fmt.Errorf("insufficient memory for %s: need %d bytes, limit %d bytes", kind, estimate.EstimatedMemory, opts.MaxMemoryBytes)
	}
	reserve := max(opts.MinFreeBytes, 0)
	if estimate.AvailableDisk >= 0 &&
		(reserve > estimate.AvailableDisk || estimate.EstimatedDisk > estimate.AvailableDisk-reserve) {
		return fmt.Errorf("insufficient disk space for %s: need %d bytes plus reserve %d, available %d", kind, estimate.EstimatedDisk, reserve, estimate.AvailableDisk)
	}
	return nil
}

// Tile rows in this band fit in a 4 KiB overflow page and a short leaf tail.
// The default layout allocates a dedicated 8 KiB overflow page for each row.
func tileArtifactPageSize(minTile, maxTile int64) int {
	const compactPage = 4 << 10
	if minTile >= compactPage && maxTile <= 5<<10 {
		return compactPage
	}
	return 0
}

// ensureArtifactTargetAvailable rejects an existing artifact path unless
// replace is set.
func ensureArtifactTargetAvailable(artifactPath string, replace bool) error {
	if _, err := os.Stat(artifactPath); err == nil && !replace {
		return fmt.Errorf("artifact already exists: %s", artifactPath)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect artifact target: %w", err)
	}
	return nil
}

// newTempArtifactDir creates the ".tinysql-artifact-*" staging directory
// (with its "database" and "indexes" subdirectories) that an artifact import
// builds inside before publishing. The caller owns cleanup, typically via
// `defer os.RemoveAll(dir)` on the returned path.
func newTempArtifactDir(parent string) (string, error) {
	tmp, err := os.MkdirTemp(parent, ".tinysql-artifact-*")
	if err != nil {
		return "", fmt.Errorf("create temporary artifact: %w", err)
	}
	for _, dir := range []string{"database", "indexes"} {
		if err := os.Mkdir(filepath.Join(tmp, dir), 0o755); err != nil {
			return "", errors.Join(fmt.Errorf("create artifact directory %s: %w", dir, err), os.RemoveAll(tmp))
		}
	}
	return tmp, nil
}

func createArtifactTables(db *storage.DB, schema MBTilesArtifactSchema) error {
	metadata := storage.NewTable("metadata", []storage.Column{{Name: "name", Type: storage.TextType}, {Name: "value", Type: storage.TextType}}, false)
	if err := metadata.CreateSecondaryIndex("metadata_name", []string{"name"}, true); err != nil {
		return err
	}
	if err := db.Put("default", metadata); err != nil {
		return fmt.Errorf("create metadata table: %w", err)
	}
	if schema == MBTilesSchemaFlat {
		tiles := storage.NewTable("tiles", []storage.Column{{Name: "z", Type: storage.IntType}, {Name: "x", Type: storage.IntType}, {Name: "y", Type: storage.IntType}, {Name: "tile_data", Type: storage.BlobType}}, false)
		if err := tiles.CreateSecondaryIndex("tiles_zxy", []string{"z", "x", "y"}, true); err != nil {
			return err
		}
		return db.Put("default", tiles)
	}
	mapTable := storage.NewTable("map", []storage.Column{{Name: "z", Type: storage.IntType}, {Name: "x", Type: storage.IntType}, {Name: "y", Type: storage.IntType}, {Name: "tile_id", Type: storage.TextType}}, false)
	if err := mapTable.CreateSecondaryIndex("map_zxy", []string{"z", "x", "y"}, true); err != nil {
		return err
	}
	if err := db.Put("default", mapTable); err != nil {
		return fmt.Errorf("create map table: %w", err)
	}
	images := storage.NewTable("images", []storage.Column{{Name: "tile_id", Type: storage.TextType}, {Name: "tile_data", Type: storage.BlobType}}, false)
	if err := images.CreateSecondaryIndex("images_tile_id", []string{"tile_id"}, true); err != nil {
		return err
	}
	if err := db.Put("default", images); err != nil {
		return fmt.Errorf("create images table: %w", err)
	}
	return nil
}

type artifactProgress struct {
	opts                                          *MBTilesArtifactOptions
	total, read, written, bytesRead, bytesWritten int64
	batchSize                                     int
	lastEmit                                      time.Time
}

func (p *artifactProgress) emit(phase string) {
	now := time.Now()
	if phase == "import" && !p.lastEmit.IsZero() && now.Sub(p.lastEmit) < p.opts.ProgressEvery && p.written < p.total {
		return
	}
	if p.opts.Progress != nil {
		p.opts.Progress(MBTilesProgress{Phase: phase, RowsRead: p.read, RowsWritten: p.written, BytesRead: p.bytesRead, BytesWritten: p.bytesWritten, TotalRows: p.total, BatchSize: p.batchSize})
	}
	p.lastEmit = now
}

const (
	artifactPayloadChunkBytes = 64 << 10
	// Retain up to 2 MiB per batch, allocated on demand. A 512-tile
	// batch averaging 3 KiB per tile fits without per-tile allocations.
	artifactPayloadChunks = 32
)

// artifactRowBatch owns reusable row cells for the paged artifact writer.
// AppendRowsFast encodes them synchronously; reset must run only after it
// succeeds. Generic importers cannot use this storage because their in-memory
// fallback retains row slices after insertion.
type artifactRowBatch struct {
	rows  [][]any
	cells []any
	width int

	payloads [artifactPayloadChunks][]byte
	chunk    int
	offset   int
}

func newArtifactRowBatch(size, width int) (artifactRowBatch, error) {
	if size <= 0 || width <= 0 || size > int(^uint(0)>>1)/width {
		return artifactRowBatch{}, errors.New("artifact batch size exceeds row capacity")
	}
	return artifactRowBatch{
		rows: make([][]any, 0, size), cells: make([]any, size*width), width: width,
	}, nil
}

func (b *artifactRowBatch) row() []any {
	start := len(b.rows) * b.width
	row := b.cells[start : start+b.width : start+b.width]
	b.rows = append(b.rows, row)
	return row
}

// copyPayload keeps driver- or source-owned bytes valid until the batch
// is written. Large tiles and batches that fill the reusable chunks get
// independent copies, so outliers cannot grow the retained buffer.
func (b *artifactRowBatch) copyPayload(data []byte) []byte {
	if len(data) == 0 || len(data) > artifactPayloadChunkBytes/2 {
		return bytes.Clone(data)
	}
	if b.offset+len(data) > artifactPayloadChunkBytes {
		b.chunk++
		b.offset = 0
	}
	if b.chunk >= len(b.payloads) {
		return bytes.Clone(data)
	}
	chunk := b.payloads[b.chunk]
	if chunk == nil {
		chunk = make([]byte, artifactPayloadChunkBytes)
		b.payloads[b.chunk] = chunk
	}
	end := b.offset + len(data)
	payload := chunk[b.offset:end:end]
	copy(payload, data)
	b.offset = end
	return payload
}

func (b *artifactRowBatch) reset() {
	clear(b.cells[:len(b.rows)*b.width])
	clear(b.rows)
	b.rows = b.rows[:0]
	b.chunk, b.offset = 0, 0
}

func (b *artifactRowBatch) flush(ctx context.Context, db *storage.DB, table string, progress *artifactProgress, opts *MBTilesArtifactOptions) error {
	if err := appendArtifactRows(ctx, db, "default", table, b.rows, cap(b.rows), progress, opts); err != nil {
		return err
	}
	b.reset()
	return nil
}

func appendArtifactRows(ctx context.Context, db *storage.DB, tenant, table string, rows [][]any, batchSize int, progress *artifactProgress, opts *MBTilesArtifactOptions) error {
	// Put stores an empty compatibility snapshot in DB.tenants. This writer
	// bypasses it, so discard it even when there are no rows to append; otherwise
	// Close can overwrite a valid empty table with that stale snapshot.
	defer db.DiscardCachedTable(tenant, table)
	for start := 0; start < len(rows); start += batchSize {
		end := start + batchSize
		if end > len(rows) {
			end = len(rows)
		}
		if err := checkContext(ctx); err != nil {
			return err
		}
		ok, err := db.AppendRowsFast(tenant, table, rows[start:end])
		if err != nil {
			return fmt.Errorf("append %s: %w", table, err)
		}
		if !ok {
			return fmt.Errorf("append %s: paged index fast path unavailable", table)
		}
		if progress != nil {
			progress.written += int64(end - start)
			for _, row := range rows[start:end] {
				if len(row) > 3 {
					if data, ok := row[len(row)-1].([]byte); ok {
						progress.bytesWritten += int64(len(data))
					}
				}
			}
			progress.emit("import")
		}
	}
	_ = opts
	return nil
}

func artifactIndexConfig(schema MBTilesArtifactSchema) map[string]any {
	if schema == MBTilesSchemaFlat {
		return map[string]any{"tiles": "tiles_zxy", "metadata": "metadata_name", "coordinate_system": "TMS"}
	}
	return map[string]any{"map": "map_zxy", "images": "images_tile_id", "metadata": "metadata_name", "coordinate_system": "TMS"}
}

func artifactTableManifest(schema MBTilesArtifactSchema, tiles, images, metadata int64) []MBTilesArtifactTable {
	out := []MBTilesArtifactTable{{Name: "metadata", Columns: []string{"name", "value"}, Rows: metadata, Indexes: []MBTilesArtifactIndex{{Name: "metadata_name", Columns: []string{"name"}, Unique: true}}}}
	if schema == MBTilesSchemaFlat {
		return append(out, MBTilesArtifactTable{Name: "tiles", Columns: []string{"z", "x", "y", "tile_data"}, Rows: tiles, Indexes: []MBTilesArtifactIndex{{Name: "tiles_zxy", Columns: []string{"z", "x", "y"}, Unique: true}}})
	}
	return append(out, MBTilesArtifactTable{Name: "map", Columns: []string{"z", "x", "y", "tile_id"}, Rows: tiles, Indexes: []MBTilesArtifactIndex{{Name: "map_zxy", Columns: []string{"z", "x", "y"}, Unique: true}}}, MBTilesArtifactTable{Name: "images", Columns: []string{"tile_id", "tile_data"}, Rows: images, Indexes: []MBTilesArtifactIndex{{Name: "images_tile_id", Columns: []string{"tile_id"}, Unique: true}}})
}

func writeJSONFile(path string, value any) error {
	b, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	return os.WriteFile(path, b, 0o644)
}

func checksumFiles(ctx context.Context, root string, names []string) (map[string]string, error) {
	out := make(map[string]string, len(names))
	buffer := make([]byte, artifactChecksumBufferSize)
	for _, name := range names {
		sum, err := checksumFileContext(ctx, filepath.Join(root, name), buffer)
		if err != nil {
			return nil, fmt.Errorf("checksum %s: %w", name, err)
		}
		out[name] = sum
	}
	return out, nil
}

func writeChecksumsFile(ctx context.Context, root string, dataChecksums map[string]string) (err error) {
	manifestSum, err := checksumFileContext(ctx, filepath.Join(root, "manifest.json"), nil)
	if err != nil {
		return err
	}
	names := make([]string, 0, len(dataChecksums)+1)
	names = append(names, "manifest.json")
	for name := range dataChecksums {
		names = append(names, name)
	}
	sort.Strings(names)
	f, err := os.OpenFile(filepath.Join(root, "checksums.sha256"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer errutil.Close(f, &err, "close artifact checksums")
	for _, name := range names {
		sum := dataChecksums[name]
		if name == "manifest.json" {
			sum = manifestSum
		}
		if _, err := fmt.Fprintf(f, "%s  %s\n", sum, name); err != nil {
			return err
		}
	}
	// The publication step syncs this file alongside the rest of the archive.
	return nil
}

// finalizeTileArtifact validates the private build and records the identity
// of the audited files before renaming them into place. Capture the identity
// before publication so a concurrent replacement cannot inherit this audit.
func finalizeTileArtifact(ctx context.Context, tmp, target string, replace bool) error {
	manifest, err := validateArtifact(ctx, tmp, auditPrivateBuild)
	if err != nil {
		return fmt.Errorf("validate temporary artifact: %w", err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "COMPLETE"), nil, 0o644); err != nil {
		return fmt.Errorf("write completion marker: %w", err)
	}
	if err := syncArtifactTree(tmp); err != nil {
		return err
	}
	fingerprint, err := artifactFingerprint(tmp)
	if err != nil {
		return err
	}
	fingerprint.retainManifest(manifest)
	if err := checkContext(ctx); err != nil {
		return err
	}
	if err := publishArtifact(tmp, target, replace); err != nil {
		return err
	}
	rememberPublishedArtifact(target, fingerprint)
	return nil
}

func syncArtifactTree(root string) (err error) {
	dataNames, err := artifactDataFileNames(root)
	if err != nil {
		return err
	}
	names := append([]string{"manifest.json"}, dataNames...)
	names = append(names, "checksums.sha256", "COMPLETE")
	for _, name := range names {
		// Opened O_RDWR (not O_RDONLY) purely so Sync has a handle with write
		// access: on Windows, FlushFileBuffers requires GENERIC_WRITE and
		// fails with "Access is denied" on a read-only handle, even though
		// the equivalent fsync on Unix accepts a read-only fd.
		f, err := os.OpenFile(filepath.Join(root, name), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		if err = f.Sync(); err != nil {
			return errors.Join(err, f.Close())
		}
		if err = f.Close(); err != nil {
			return err
		}
	}
	for _, dir := range []string{"database", "indexes", "."} {
		if err := syncArtifactDirectory(filepath.Join(root, dir)); err != nil {
			return err
		}
	}
	return nil
}

func syncArtifactDirectory(dir string) (err error) {
	if runtime.GOOS == "windows" {
		// FlushFileBuffers does not support directory handles.
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer errutil.Close(d, &err, "close artifact directory")
	if err := d.Sync(); err != nil {
		return fmt.Errorf("sync artifact directory %s: %w", dir, err)
	}
	return nil
}

func publishArtifact(tmp, target string, replace bool) error {
	target = filepath.Clean(target)
	parent := filepath.Dir(target)
	backup := target + ".rollback"
	hadPrevious := false
	if replace {
		if _, err := os.Lstat(backup); err == nil {
			return fmt.Errorf("artifact backup already exists at %q", backup)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if _, err := os.Lstat(target); err == nil {
			if err := os.Rename(target, backup); err != nil {
				return err
			}
			hadPrevious = true
			if err := syncArtifactDirectory(parent); err != nil {
				return restoreArtifactBackup(parent, backup, target, err)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := os.Rename(tmp, target); err != nil {
		if hadPrevious {
			return restoreArtifactBackup(parent, backup, target, err)
		}
		return err
	}
	if err := syncArtifactDirectory(parent); err != nil {
		return fmt.Errorf("artifact installed at %q, but publication sync failed: %w", target, err)
	}
	if hadPrevious {
		if err := os.RemoveAll(backup); err != nil {
			return fmt.Errorf("artifact installed at %q, but removing backup %q failed: %w", target, backup, err)
		}
		if err := syncArtifactDirectory(parent); err != nil {
			return fmt.Errorf("artifact installed at %q, but backup removal sync failed: %w", target, err)
		}
	}
	return nil
}

func restoreArtifactBackup(parent, backup, target string, publishErr error) error {
	if err := os.Rename(backup, target); err != nil {
		return errors.Join(publishErr, fmt.Errorf("restore artifact backup %q: %w", backup, err))
	}
	return errors.Join(publishErr, syncArtifactDirectory(parent))
}
