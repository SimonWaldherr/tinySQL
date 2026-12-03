//go:build !js && !wasm && !baremetal

package importer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ImportTileArtifact streams a repeatable tile source directly into a
// validated, atomically published artifact. It never creates or opens an
// intermediate SQLite/MBTiles database.
func ImportTileArtifact(ctx context.Context, source TileArtifactSource, artifactPath string, opts *MBTilesArtifactOptions) (result *MBTilesArtifactResult, err error) {
	if source == nil {
		return nil, errors.New("tile artifact source is nil")
	}
	if opts == nil {
		opts = &MBTilesArtifactOptions{}
	}
	opts, err = cloneArtifactOptions(opts)
	if err != nil {
		return nil, fmt.Errorf("copy tile artifact options: %w", err)
	}
	applyArtifactOptionDefaults(opts)
	if opts.Schema == "" || opts.Schema == MBTilesSchemaAuto {
		opts.Schema = MBTilesSchemaFlat
	}
	if opts.Schema != MBTilesSchemaFlat && opts.Schema != MBTilesSchemaNormalized {
		return nil, fmt.Errorf("unsupported tile stream artifact schema %q", opts.Schema)
	}
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	info, err := source.Info(ctx)
	if err != nil {
		return nil, fmt.Errorf("inspect tile source: %w", err)
	}
	if info.SourceBytes < 0 || info.TileCount < 0 || info.TileBytes < 0 || info.MaxTileBytes < 0 {
		return nil, errors.New("tile source info contains a negative size or count")
	}
	if info.TileCount == 0 {
		return nil, errors.New("tile source contains no tiles")
	}
	if info.MaxTileBytes > info.TileBytes {
		return nil, errors.New("tile source max tile size exceeds total tile bytes")
	}
	pageSize := 0
	// With only a total and a maximum, equality proves that every tile
	// has this size. Divide first to allow counts whose product may overflow.
	if info.TileBytes/info.TileCount == info.MaxTileBytes && info.TileBytes%info.TileCount == 0 {
		pageSize = tileArtifactPageSize(info.MaxTileBytes, info.MaxTileBytes)
	}
	estimatedMemory, estimatedDisk, err := estimateDirectTileResources(info, opts.BatchSize, opts.Schema)
	if err != nil {
		return nil, err
	}
	parent := filepath.Dir(filepath.Clean(artifactPath))
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return nil, fmt.Errorf("create artifact parent: %w", err)
	}
	estimate := MBTilesResourceEstimate{
		SourceBytes:     info.SourceBytes,
		TileCount:       info.TileCount,
		MapRows:         info.TileCount,
		ImageRows:       info.TileCount,
		MetadataRows:    int64(len(info.Metadata)),
		EstimatedMemory: estimatedMemory,
		EstimatedDisk:   estimatedDisk,
		AvailableDisk:   availableDiskBytes(parent),
		BatchSize:       opts.BatchSize,
	}
	if opts.Progress != nil {
		opts.Progress(MBTilesProgress{Phase: "preflight", TotalRows: estimate.TileCount, BatchSize: opts.BatchSize, Estimate: &estimate})
	}
	if err := checkArtifactResourceBudget(estimate, opts, "tile stream import"); err != nil {
		return nil, err
	}
	if err := ensureArtifactTargetAvailable(artifactPath, opts.ReplaceExisting); err != nil {
		return nil, err
	}
	tmp, err := newTempArtifactDir(parent)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cleanupErr := os.RemoveAll(tmp); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("remove temporary artifact: %w", cleanupErr))
		}
	}()
	db, err := storage.OpenPagedArtifactBuilder(filepath.Join(tmp, "database"), opts.MaxMemoryBytes, pageSize)
	if err != nil {
		return nil, fmt.Errorf("create paged-index database: %w", err)
	}
	defer func() {
		if db != nil {
			errutil.Close(db, &err, "close temporary artifact database")
		}
	}()
	if err := createArtifactTables(db, opts.Schema); err != nil {
		return nil, err
	}
	metadataRows, metadataDigest := directMetadataRows(info.Metadata)
	if err := appendArtifactRows(ctx, db, "default", "metadata", metadataRows, opts.BatchSize, nil, opts); err != nil {
		return nil, err
	}
	progress := &artifactProgress{opts: opts, total: info.TileCount, batchSize: opts.BatchSize}
	tileDigest := newArtifactTileDigest()
	batch, err := newArtifactRowBatch(opts.BatchSize, 4)
	if err != nil {
		return nil, err
	}
	table := "tiles"
	var images *artifactImageBatch
	if opts.Schema == MBTilesSchemaNormalized {
		table = "map"
		images, err = newArtifactImageBatch(opts.BatchSize)
		if err != nil {
			return nil, err
		}
		defer func() {
			if images != nil {
				images.closeLookup()
			}
		}()
	}
	flush := func() error {
		if images != nil {
			if err := images.flush(ctx, db, progress); err != nil {
				return err
			}
		}
		return batch.flush(ctx, db, table, progress, opts)
	}
	var actualBytes, actualMax int64
	err = source.ScanTiles(ctx, func(tile TileArtifactTile) error {
		if err := checkContext(ctx); err != nil {
			return err
		}
		if err := validateTileCoordinate(tile.Z, tile.X, tile.Y); err != nil {
			return err
		}
		if progress.read >= info.TileCount {
			return fmt.Errorf("tile source emitted more than declared %d tiles", info.TileCount)
		}
		size := int64(len(tile.Data))
		if size > info.MaxTileBytes || size > info.TileBytes-actualBytes {
			return fmt.Errorf("tile source exceeded declared byte counts at %d/%d/%d", tile.Z, tile.X, tile.Y)
		}
		actualBytes += size
		if size > actualMax {
			actualMax = size
		}
		tileDigest.add(tile.Z, tile.X, tile.Y, tile.Data)
		progress.read++
		progress.bytesRead += size
		row := batch.row()
		row[0], row[1], row[2] = tile.Z, tile.X, tile.Y
		if images == nil {
			row[3] = batch.copyPayload(tile.Data)
		} else {
			id, err := images.tileID(db, tile.Data)
			if err != nil {
				return err
			}
			row[3] = id
		}
		if len(batch.rows) == opts.BatchSize {
			return flush()
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan tile source: %w", err)
	}
	if err := flush(); err != nil {
		return nil, err
	}
	if progress.read != info.TileCount || actualBytes != info.TileBytes || actualMax != info.MaxTileBytes {
		return nil, fmt.Errorf("tile source changed during import: tiles=%d/%d bytes=%d/%d max=%d/%d", progress.read, info.TileCount, actualBytes, info.TileBytes, actualMax, info.MaxTileBytes)
	}
	imageRows := info.TileCount
	if images != nil {
		imageRows = images.written
		images.closeLookup()
		images = nil
	}
	if err := db.Close(); err != nil {
		return nil, fmt.Errorf("close imported database: %w", err)
	}
	db = nil
	debug.FreeOSMemory()
	indexConfig := artifactIndexConfig(opts.Schema)
	if err := writeJSONFile(filepath.Join(tmp, "indexes", "config.json"), indexConfig); err != nil {
		return nil, err
	}
	sourceName := filepath.Base(info.Name)
	if sourceName == "." || sourceName == "" {
		sourceName = "tile-stream"
	}
	manifest := MBTilesArtifactManifest{
		FormatVersion:  mbtilesArtifactFormatVersion,
		TinySQLVersion: "v0.29.0",
		Schema:         opts.Schema,
		CreatedAt:      time.Now().UTC(),
		Source:         sourceName,
		SourceBytes:    info.SourceBytes,
		Resources:      estimate,
		Provenance:     opts.Provenance,
		Tables:         artifactTableManifest(opts.Schema, info.TileCount, imageRows, int64(len(metadataRows))),
		IndexConfig:    indexConfig,
		Checksums:      map[string]string{},
	}
	dataNames, err := artifactDataFileNames(tmp)
	if err != nil {
		return nil, err
	}
	manifest.Checksums, err = checksumFiles(ctx, tmp, dataNames)
	if err != nil {
		return nil, err
	}
	manifest.IndexConfig["tile_digest_sha256"] = tileDigest.sumHex()
	manifest.IndexConfig["metadata_digest_sha256"] = metadataDigest
	if err := writeJSONFile(filepath.Join(tmp, "manifest.json"), manifest); err != nil {
		return nil, err
	}
	if err := writeChecksumsFile(ctx, tmp, manifest.Checksums); err != nil {
		return nil, err
	}
	if err := finalizeTileArtifact(ctx, tmp, artifactPath, opts.ReplaceExisting); err != nil {
		return nil, err
	}
	if opts.Progress != nil {
		opts.Progress(MBTilesProgress{Phase: "published", RowsRead: info.TileCount, RowsWritten: info.TileCount, TotalRows: info.TileCount, BatchSize: opts.BatchSize})
	}
	return &MBTilesArtifactResult{ArtifactPath: artifactPath, Manifest: manifest, Estimate: estimate}, nil
}

func estimateDirectTileResources(info TileArtifactInfo, batchSize int, schema MBTilesArtifactSchema) (memory, disk int64, err error) {
	const maxInt64 = int64(^uint64(0) >> 1)
	batch := int64(batchSize)
	if batch <= 0 {
		return 0, 0, errors.New("tile stream batch size must be positive")
	}
	batchRowBytes, artifactRowBytes := importBatchRowBytes, importArtifactRowBytes
	if schema == MBTilesSchemaNormalized {
		// Budget an image and a coordinate row per tile, even when many
		// coordinates ultimately share the same image.
		batchRowBytes *= 2
		artifactRowBytes *= 2
	}
	if batch > (maxInt64-importBatchFixedBytes)/batchRowBytes {
		return 0, 0, errors.New("tile stream memory estimate overflows")
	}
	overhead := batch*batchRowBytes + importBatchFixedBytes
	if info.MaxTileBytes > (maxInt64-overhead)/batch {
		return 0, 0, errors.New("tile stream memory estimate overflows")
	}
	memory = info.MaxTileBytes*batch + overhead
	if info.TileCount > (maxInt64-importArtifactFixedBytes-info.TileBytes)/artifactRowBytes {
		return 0, 0, errors.New("tile stream disk estimate overflows")
	}
	disk = info.TileBytes + info.TileCount*artifactRowBytes + importArtifactFixedBytes
	return memory, disk, nil
}

const (
	importBatchRowBytes      int64 = 768
	importBatchFixedBytes    int64 = 2 << 20
	importArtifactRowBytes   int64 = 320
	importArtifactFixedBytes int64 = 8 << 20
)

func directMetadataRows(metadata map[string]string) ([][]any, string) {
	names := make([]string, 0, len(metadata))
	for name := range metadata {
		names = append(names, name)
	}
	sort.Strings(names)
	rows := make([][]any, 0, len(names))
	h := sha256.New()
	for _, name := range names {
		value := metadata[name]
		rows = append(rows, []any{name, value})
		hashMetadata(h, name, value)
	}
	return rows, hex.EncodeToString(h.Sum(nil))
}
