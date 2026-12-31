//go:build sqliteimport && !js && !wasm && !baremetal

package tileartifact

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/sqliteconn"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type artifactSourceSchema string

const (
	artifactSourceFlat       artifactSourceSchema = "flat"
	artifactSourceNormalized artifactSourceSchema = "normalized"
)

// ImportMBTilesArtifact builds a bounded paged-index database in a temporary
// sibling directory and publishes it only after checksums and logical index
// validation succeed. The source is opened read-only and is never modified.
func ImportMBTilesArtifact(ctx context.Context, sourcePath, artifactPath string, opts *MBTilesArtifactOptions) (result *MBTilesArtifactResult, err error) {
	if opts == nil {
		opts = &MBTilesArtifactOptions{}
	}
	opts, err = cloneArtifactOptions(opts)
	if err != nil {
		return nil, fmt.Errorf("copy MBTiles artifact options: %w", err)
	}
	applyArtifactOptionDefaults(opts)
	if opts.Schema == "" {
		opts.Schema = MBTilesSchemaAuto
	}
	if opts.Schema != MBTilesSchemaAuto && opts.Schema != MBTilesSchemaFlat && opts.Schema != MBTilesSchemaNormalized {
		return nil, fmt.Errorf("unsupported MBTiles artifact schema %q", opts.Schema)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	parent := filepath.Dir(filepath.Clean(artifactPath))
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return nil, fmt.Errorf("create artifact parent: %w", err)
	}

	info, err := os.Stat(sourcePath)
	if err != nil {
		return nil, fmt.Errorf("stat MBTiles source: %w", err)
	}
	src, err := sqliteconn.OpenArchive(sourcePath)
	if err != nil {
		return nil, fmt.Errorf("open MBTiles source: %w", err)
	}
	defer func() {
		if src != nil {
			errutil.Close(src, &err, "close MBTiles source database")
		}
	}()
	if err := src.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping MBTiles source: %w", err)
	}

	sourceSchema, err := detectArtifactSourceSchema(ctx, src)
	if err != nil {
		return nil, err
	}
	plan, err := planMBTilesImport(ctx, src, sourceSchema, info.Size(), filepath.Dir(artifactPath), opts)
	if err != nil {
		return nil, err
	}
	estimate := plan.estimate
	if opts.Progress != nil {
		opts.Progress(MBTilesProgress{Phase: "preflight", TotalRows: estimate.TileCount, BatchSize: estimate.BatchSize, Estimate: &estimate})
	}
	if err := checkArtifactResourceBudget(estimate, opts, "MBTiles import"); err != nil {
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

	db, err := storage.OpenPagedArtifactBuilder(filepath.Join(tmp, "database"), opts.MaxMemoryBytes, plan.pageSize)
	if err != nil {
		return nil, fmt.Errorf("create paged-index database: %w", err)
	}
	defer func() {
		if db != nil {
			errutil.Close(db, &err, "close temporary artifact database")
		}
	}()

	metadataRows, metadataDigest, err := readArtifactMetadata(ctx, src, estimate.MetadataRows)
	if err != nil {
		return nil, err
	}
	destinationSchema := opts.Schema
	if destinationSchema == MBTilesSchemaAuto {
		if sourceSchema == artifactSourceFlat {
			destinationSchema = MBTilesSchemaFlat
		} else {
			destinationSchema = MBTilesSchemaNormalized
		}
	}
	if destinationSchema == MBTilesSchemaFlat {
		if err := createArtifactTables(db, MBTilesSchemaFlat); err != nil {
			return nil, err
		}
	} else if err := createArtifactTables(db, MBTilesSchemaNormalized); err != nil {
		return nil, err
	}
	if err := appendArtifactRows(ctx, db, "default", "metadata", metadataRows, opts.BatchSize, nil, opts); err != nil {
		return nil, err
	}

	tileDigest := newArtifactTileDigest()
	progress := &artifactProgress{opts: opts, total: estimate.TileCount, batchSize: opts.BatchSize}
	imageRows := estimate.ImageRows
	switch {
	case sourceSchema == artifactSourceFlat && destinationSchema == MBTilesSchemaFlat:
		err = importFlatToFlat(ctx, src, db, progress, tileDigest)
	case sourceSchema == artifactSourceFlat && destinationSchema == MBTilesSchemaNormalized:
		imageRows, err = importFlatToNormalized(ctx, src, db, progress, tileDigest)
	case sourceSchema == artifactSourceNormalized && destinationSchema == MBTilesSchemaNormalized:
		err = importNormalizedToNormalized(ctx, src, db, progress, tileDigest)
	case sourceSchema == artifactSourceNormalized && destinationSchema == MBTilesSchemaFlat:
		err = importNormalizedToFlat(ctx, src, db, progress, tileDigest)
	}
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if progress.read != estimate.TileCount {
		return nil, fmt.Errorf("MBTiles source yielded %d tiles, expected %d", progress.read, estimate.TileCount)
	}
	if err := db.Close(); err != nil {
		return nil, fmt.Errorf("close imported database: %w", err)
	}
	db = nil
	if err := src.Close(); err != nil {
		return nil, fmt.Errorf("close MBTiles source database: %w", err)
	}
	src = nil

	// Drop the writer and SQLite source caches before starting validation.
	debug.FreeOSMemory()

	indexConfig := artifactIndexConfig(destinationSchema)
	if err := writeJSONFile(filepath.Join(tmp, "indexes", "config.json"), indexConfig); err != nil {
		return nil, err
	}
	manifest := MBTilesArtifactManifest{
		FormatVersion:  mbtilesArtifactFormatVersion,
		TinySQLVersion: "v0.29.0",
		Schema:         destinationSchema,
		CreatedAt:      time.Now().UTC(),
		Source:         filepath.Base(sourcePath),
		SourceBytes:    info.Size(),
		Resources:      estimate,
		Provenance:     opts.Provenance,
		Tables:         artifactTableManifest(destinationSchema, estimate.TileCount, imageRows, int64(len(metadataRows))),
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
		opts.Progress(MBTilesProgress{Phase: "published", RowsRead: estimate.TileCount, RowsWritten: estimate.TileCount, TotalRows: estimate.TileCount, BatchSize: opts.BatchSize})
	}
	return &MBTilesArtifactResult{ArtifactPath: artifactPath, Manifest: manifest, Estimate: estimate}, nil
}

func detectArtifactSourceSchema(ctx context.Context, db *sql.DB) (artifactSourceSchema, error) {
	flat, err := artifactTableExists(ctx, db, "tiles")
	if err != nil {
		return "", err
	}
	if flat {
		return artifactSourceFlat, nil
	}
	normMap, err := artifactTableExists(ctx, db, "map")
	if err != nil {
		return "", err
	}
	normImages, err := artifactTableExists(ctx, db, "images")
	if err != nil {
		return "", err
	}
	if normMap && normImages {
		return artifactSourceNormalized, nil
	}
	return "", errors.New("MBTiles source has neither tiles nor map/images schema")
}

func artifactTableExists(ctx context.Context, db *sql.DB, table string) (bool, error) {
	var name string
	err := db.QueryRowContext(ctx, "SELECT name FROM sqlite_master WHERE type='table' AND name=?", table).Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect MBTiles schema: %w", err)
	}
	return true, nil
}

type mbtilesImportPlan struct {
	estimate MBTilesResourceEstimate
	pageSize int
}

// Incremental MBTiles archives can retain obsolete payloads. Keep planning
// and copying on the same set of reachable IDs. IN avoids multiplying a
// shared image by the number of coordinates referencing it.
const reachableImages = " FROM images WHERE tile_id IN (SELECT tile_id FROM map)"

func planMBTilesImport(ctx context.Context, db *sql.DB, schema artifactSourceSchema, sourceBytes int64, diskPath string, opts *MBTilesArtifactOptions) (mbtilesImportPlan, error) {
	var rows, maxTile, totalTileBytes, minTile int64
	var query string
	flatten := schema == artifactSourceNormalized && opts.Schema == MBTilesSchemaFlat
	if schema == artifactSourceFlat {
		query = `SELECT COUNT(*), COALESCE(MAX(length(tile_data)),0), COALESCE(SUM(length(tile_data)),0),
			COALESCE(MIN(CASE WHEN typeof(tile_data)='blob' THEN length(tile_data) ELSE 0 END),0) FROM tiles`
	} else if flatten {
		query = "SELECT COUNT(*), 0, 0, 0 FROM images"
	} else {
		query = "SELECT COUNT(*), COALESCE(MAX(length(tile_data)),0), COALESCE(SUM(length(tile_data)),0), 0" + reachableImages
	}
	if err := db.QueryRowContext(ctx, query).Scan(&rows, &maxTile, &totalTileBytes, &minTile); err != nil {
		return mbtilesImportPlan{}, fmt.Errorf("estimate MBTiles resources: %w", err)
	}
	mapRows, imageRows := rows, rows
	if schema == artifactSourceNormalized {
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM map").Scan(&mapRows); err != nil {
			return mbtilesImportPlan{}, fmt.Errorf("count normalized MBTiles map: %w", err)
		}
	}
	// Flattening writes a payload for each map row, even when coordinates
	// share an image. Estimate that output rather than the deduplicated source.
	outputRows := rows
	if flatten {
		var matched int64
		if err := db.QueryRowContext(ctx, `
			SELECT COUNT(*), COALESCE(MAX(length(i.tile_data)),0), COALESCE(SUM(length(i.tile_data)),0)
			FROM map AS m JOIN images AS i ON i.tile_id=m.tile_id
		`).Scan(&matched, &maxTile, &totalTileBytes); err != nil {
			return mbtilesImportPlan{}, fmt.Errorf("estimate flattened MBTiles resources: %w", err)
		}
		if matched != mapRows {
			return mbtilesImportPlan{}, fmt.Errorf("normalized MBTiles map has %d rows but joins to %d images", mapRows, matched)
		}
		outputRows = mapRows
	}
	var metadataRows int64
	if exists, err := artifactTableExists(ctx, db, "metadata"); err != nil {
		return mbtilesImportPlan{}, err
	} else if exists {
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM metadata").Scan(&metadataRows); err != nil {
			return mbtilesImportPlan{}, fmt.Errorf("count MBTiles metadata: %w", err)
		}
	}
	estimateSchema := MBTilesSchemaFlat
	if schema == artifactSourceFlat && opts.Schema == MBTilesSchemaNormalized {
		estimateSchema = MBTilesSchemaNormalized
	}
	memory, disk, err := estimateDirectTileResources(TileArtifactInfo{
		TileCount: outputRows, MaxTileBytes: maxTile, TileBytes: totalTileBytes,
	}, opts.BatchSize, estimateSchema)
	if err != nil {
		return mbtilesImportPlan{}, fmt.Errorf("estimate MBTiles resources: %w", err)
	}
	if sourceBytes > math.MaxInt64-disk {
		return mbtilesImportPlan{}, errors.New("MBTiles disk estimate overflows")
	}
	disk += sourceBytes
	return mbtilesImportPlan{
		estimate: MBTilesResourceEstimate{
			SourceBytes: sourceBytes, TileCount: mapRows, MapRows: mapRows, ImageRows: imageRows, MetadataRows: metadataRows,
			EstimatedMemory: memory, EstimatedDisk: disk,
			AvailableDisk: availableDiskBytes(diskPath), BatchSize: opts.BatchSize,
		},
		pageSize: tileArtifactPageSize(minTile, maxTile),
	}, nil
}

func readArtifactMetadata(ctx context.Context, db *sql.DB, metadataRows int64) (out [][]any, digest string, err error) {
	rows := [][]any{}
	h := sha256.New()
	if metadataRows == 0 {
		return rows, hex.EncodeToString(h.Sum(nil)), nil
	}
	sqlRows, err := db.QueryContext(ctx, "SELECT name,value FROM metadata ORDER BY name")
	if err != nil {
		return nil, "", fmt.Errorf("read MBTiles metadata: %w", err)
	}
	defer errutil.Close(sqlRows, &err, "close artifact metadata rows")
	for sqlRows.Next() {
		var name, value sql.NullString
		if err := sqlRows.Scan(&name, &value); err != nil {
			return nil, "", fmt.Errorf("scan MBTiles metadata: %w", err)
		}
		if !name.Valid || !value.Valid {
			return nil, "", errors.New("MBTiles metadata contains NULL name/value")
		}
		rows = append(rows, []any{name.String, value.String})
		hashMetadata(h, name.String, value.String)
	}
	if err := sqlRows.Err(); err != nil {
		return nil, "", fmt.Errorf("read MBTiles metadata: %w", err)
	}
	return rows, hex.EncodeToString(h.Sum(nil)), nil
}

func queryFlatArtifactTiles(ctx context.Context, src *sql.DB) (*sql.Rows, error) {
	const ordered = `
		SELECT zoom_level,tile_column,tile_row,tile_data FROM tiles
		ORDER BY zoom_level,tile_column,tile_row`
	var sortRowIDs bool
	if err := src.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pragma_table_list
			WHERE schema='main' AND name='tiles' AND type='table' AND wr=0
		)
		AND NOT EXISTS (
			SELECT 1 FROM pragma_index_list('tiles','main') AS i
			JOIN pragma_index_xinfo(i.name,'main') AS c ON c.seqno=0
			WHERE i.partial=0 AND lower(c.name)='zoom_level'
		)
		AND NOT EXISTS (
			SELECT 1 FROM pragma_table_xinfo('tiles','main') WHERE lower(name)='_rowid_'
		)`).Scan(&sortRowIDs); err != nil {
		return nil, fmt.Errorf("inspect flat MBTiles table: %w", err)
	}
	if !sortRowIDs {
		return src.QueryContext(ctx, ordered)
	}
	// Without a full index beginning with zoom_level, SQLite must sort the
	// whole input to return coordinate order. Keep tile_data out of that sort.
	// LIMIT -1 keeps the coordinate scan separate from the row-ID lookup.
	return src.QueryContext(ctx, `
		SELECT z,x,y,(SELECT tile_data FROM tiles WHERE tiles._rowid_=sorted.id)
		FROM (
			SELECT zoom_level AS z,tile_column AS x,tile_row AS y,_rowid_ AS id
			FROM tiles ORDER BY zoom_level,tile_column,tile_row LIMIT -1
		) AS sorted`)
}

func importFlatToFlat(ctx context.Context, src *sql.DB, db *storage.DB, p *artifactProgress, digest *artifactTileDigest) (err error) {
	rows, err := queryFlatArtifactTiles(ctx, src)
	if err != nil {
		return fmt.Errorf("query flat MBTiles: %w", err)
	}
	defer errutil.Close(rows, &err, "close flat tile rows")
	batch, err := newArtifactRowBatch(p.batchSize, 4)
	if err != nil {
		return err
	}
	var z, x, y int
	var data sql.RawBytes
	for rows.Next() {
		if err := rows.Scan(&z, &x, &y, &data); err != nil {
			return err
		}
		if err := validateTileCoordinate(z, x, y); err != nil {
			return err
		}
		digest.add(z, x, y, data)
		p.read++
		p.bytesRead += int64(len(data))
		row := batch.row()
		row[0], row[1], row[2], row[3] = z, x, y, batch.copyPayload(data)
		if len(batch.rows) == p.batchSize {
			if err := batch.flush(ctx, db, "tiles", p, nil); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return batch.flush(ctx, db, "tiles", p, nil)
}

func importFlatToNormalized(ctx context.Context, src *sql.DB, db *storage.DB, p *artifactProgress, digest *artifactTileDigest) (_ int64, err error) {
	rows, err := queryFlatArtifactTiles(ctx, src)
	if err != nil {
		return 0, fmt.Errorf("query flat MBTiles: %w", err)
	}
	defer errutil.Close(rows, &err, "close flat tile rows")
	mapRows, err := newArtifactRowBatch(p.batchSize, 4)
	if err != nil {
		return 0, err
	}
	images, err := newArtifactImageBatch(p.batchSize)
	if err != nil {
		return 0, err
	}
	defer images.closeLookup()
	flush := func() error {
		if err := images.flush(ctx, db, p); err != nil {
			return err
		}
		return mapRows.flush(ctx, db, "map", p, nil)
	}
	var z, x, y int
	var data sql.RawBytes
	for rows.Next() {
		if err := rows.Scan(&z, &x, &y, &data); err != nil {
			return 0, err
		}
		if err := validateTileCoordinate(z, x, y); err != nil {
			return 0, err
		}
		id, err := images.tileID(db, data)
		if err != nil {
			return 0, err
		}
		digest.add(z, x, y, data)
		p.read++
		p.bytesRead += int64(len(data))
		mapRow := mapRows.row()
		mapRow[0], mapRow[1], mapRow[2], mapRow[3] = z, x, y, id
		if len(mapRows.rows) == p.batchSize {
			if err := flush(); err != nil {
				return 0, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if err := flush(); err != nil {
		return 0, err
	}
	return images.written, nil
}

func queryNormalizedArtifactTiles(ctx context.Context, src *sql.DB, includeTileID bool) (*sql.Rows, error) {
	columns := "SELECT m.zoom_level,m.tile_column,m.tile_row,"
	if includeTileID {
		columns += "m.tile_id,"
	}
	columns += "i.tile_data"
	const order = " ORDER BY m.zoom_level,m.tile_column,m.tile_row"
	var sortMapFirst bool
	if err := src.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM pragma_index_list('images','main') AS i
		JOIN pragma_index_xinfo(i.name,'main') AS c ON c.seqno=0
		WHERE i.partial=0 AND lower(c.name)='tile_id'
	) AND NOT EXISTS (
		SELECT 1 FROM pragma_index_list('map','main') AS i
		JOIN pragma_index_xinfo(i.name,'main') AS c ON lower(c.name)=CASE c.seqno
			WHEN 0 THEN 'zoom_level' WHEN 1 THEN 'tile_column' WHEN 2 THEN 'tile_row' END
		WHERE i.partial=0
		GROUP BY i.name HAVING count(*)=3 AND min(c.desc)=max(c.desc)
	)`).Scan(&sortMapFirst); err != nil {
		return nil, fmt.Errorf("inspect normalized MBTiles indexes: %w", err)
	}
	if !sortMapFirst {
		return src.QueryContext(ctx, columns+` FROM map m JOIN images i ON i.tile_id=m.tile_id`+order)
	}
	// Sort coordinates and IDs before joining payloads. LIMIT keeps SQLite
	// from flattening the sort into the join, and CROSS JOIN lets the ordered
	// map drive the indexed lookups. Keep the outer ORDER BY as the result
	// contract even when SQLite can satisfy it from the inner scan.
	return src.QueryContext(ctx, columns+`
		FROM (
			SELECT zoom_level,tile_column,tile_row,tile_id
			FROM map ORDER BY zoom_level,tile_column,tile_row LIMIT -1
		) AS m CROSS JOIN images AS i ON i.tile_id=m.tile_id`+order)
}

func importNormalizedToNormalized(ctx context.Context, src *sql.DB, db *storage.DB, p *artifactProgress, digest *artifactTileDigest) (err error) {
	rows, err := queryNormalizedArtifactTiles(ctx, src, true)
	if err != nil {
		return fmt.Errorf("query normalized MBTiles: %w", err)
	}
	defer errutil.Close(rows, &err, "close normalized tile rows")
	batch, err := newArtifactRowBatch(p.batchSize, 4)
	if err != nil {
		return err
	}
	var z, x, y int
	var id string
	// This pass hashes the payload before the next row and only retains tile IDs.
	var data sql.RawBytes
	for rows.Next() {
		if err := rows.Scan(&z, &x, &y, &id, &data); err != nil {
			return err
		}
		if err := validateTileCoordinate(z, x, y); err != nil {
			return err
		}
		digest.add(z, x, y, data)
		p.read++
		p.bytesRead += int64(len(data))
		row := batch.row()
		row[0], row[1], row[2], row[3] = z, x, y, id
		if len(batch.rows) == p.batchSize {
			if err := batch.flush(ctx, db, "map", p, nil); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := batch.flush(ctx, db, "map", p, nil); err != nil {
		return err
	}
	return importNormalizedImages(ctx, src, db, p)
}

func importNormalizedToFlat(ctx context.Context, src *sql.DB, db *storage.DB, p *artifactProgress, digest *artifactTileDigest) (err error) {
	rows, err := queryNormalizedArtifactTiles(ctx, src, false)
	if err != nil {
		return fmt.Errorf("query normalized MBTiles: %w", err)
	}
	defer errutil.Close(rows, &err, "close normalized tile rows")
	batch, err := newArtifactRowBatch(p.batchSize, 4)
	if err != nil {
		return err
	}
	var z, x, y int
	var data sql.RawBytes
	for rows.Next() {
		if err := rows.Scan(&z, &x, &y, &data); err != nil {
			return err
		}
		if err := validateTileCoordinate(z, x, y); err != nil {
			return err
		}
		digest.add(z, x, y, data)
		p.read++
		p.bytesRead += int64(len(data))
		row := batch.row()
		row[0], row[1], row[2], row[3] = z, x, y, batch.copyPayload(data)
		if len(batch.rows) == p.batchSize {
			if err := batch.flush(ctx, db, "tiles", p, nil); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return batch.flush(ctx, db, "tiles", p, nil)
}

func importNormalizedImages(ctx context.Context, src *sql.DB, db *storage.DB, p *artifactProgress) (err error) {
	rows, err := src.QueryContext(ctx, "SELECT tile_id,tile_data"+reachableImages+" ORDER BY tile_id")
	if err != nil {
		return err
	}
	defer errutil.Close(rows, &err, "close normalized image rows")
	batch, err := newArtifactRowBatch(p.batchSize, 2)
	if err != nil {
		return err
	}
	var id string
	var data sql.RawBytes
	for rows.Next() {
		if err := rows.Scan(&id, &data); err != nil {
			return err
		}
		row := batch.row()
		row[0], row[1] = id, batch.copyPayload(data)
		if len(batch.rows) == p.batchSize {
			if err := batch.flush(ctx, db, "images", nil, nil); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return batch.flush(ctx, db, "images", nil, nil)
}
