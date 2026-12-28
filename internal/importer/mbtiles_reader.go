//go:build !js && !wasm && !baremetal

package importer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
	"github.com/SimonWaldherr/tinySQL/internal/tileindex"
)

// OpenMBTilesReader validates the complete artifact before returning a reader.
func OpenMBTilesReader(ctx context.Context, artifactPath string, maxMemoryBytes int64) (*MBTilesReader, error) {
	snapshot, err := validateArtifactSnapshot(ctx, artifactPath, auditTileReader)
	if err != nil {
		return nil, err
	}
	return snapshot.openReader(ctx, artifactPath, maxMemoryBytes)
}

// OpenMBTilesReaders opens independent readers for one audited revision.
func OpenMBTilesReaders(ctx context.Context, artifactPath string, maxMemoryBytes int64, count int) ([]*MBTilesReader, error) {
	if count < 1 {
		return nil, errors.New("tile reader count must be positive")
	}
	snapshot, err := validateArtifactSnapshot(ctx, artifactPath, auditTileReader)
	if err != nil {
		return nil, err
	}
	readers := make([]*MBTilesReader, 0, count)
	for i := range count {
		reader, err := snapshot.openReader(ctx, artifactPath, maxMemoryBytes)
		if err != nil {
			for _, opened := range readers {
				err = errors.Join(err, opened.Close())
			}
			return nil, fmt.Errorf("open tile reader %d: %w", i+1, err)
		}
		readers = append(readers, reader)
	}
	return readers, nil
}

func (snapshot artifactSnapshot) openReader(ctx context.Context, artifactPath string, maxMemoryBytes int64) (*MBTilesReader, error) {
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	db, err := openArtifactDatabase(artifactPath, maxMemoryBytes, snapshot.pageFile)
	if err != nil {
		return nil, err
	}
	reader := &MBTilesReader{db: db, manifest: snapshot.manifest}
	if err := reader.prepareIndexes(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return reader, nil
}

func (r *MBTilesReader) prepareIndexes() error {
	var err error
	r.metadataIndex, err = requirePagedIndex(r.db, "metadata", "metadata_name")
	if err != nil {
		return err
	}
	if r.manifest.Schema == MBTilesSchemaFlat {
		r.tileIndex, err = requirePagedIndex(r.db, "tiles", "tiles_zxy")
		return err
	}
	r.tileIndex, err = requirePagedIndex(r.db, "map", "map_zxy")
	if err != nil {
		return err
	}
	r.imageIndex, err = requirePagedIndex(r.db, "images", "images_tile_id")
	return err
}

func requirePagedIndex(db *storage.DB, table, index string) (*storage.PagedIndexLocator, error) {
	locator, found, err := db.LocatePagedIndex("default", table, index)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("MBTiles reader index %s.%s is missing", table, index)
	}
	return locator, nil
}

func (r *MBTilesReader) Manifest() *MBTilesArtifactManifest {
	if r == nil || r.manifest == nil {
		return nil
	}
	return cloneReaderManifest(r.manifest)
}

// cloneReaderManifest keeps the audited manifest private. In
// particular, Provenance and IndexConfig can contain nested JSON values, so a
// shallow struct copy would allow a caller to mutate a later Manifest result.
func cloneReaderManifest(in *MBTilesArtifactManifest) *MBTilesArtifactManifest {
	if in == nil {
		return nil
	}
	out := *in
	out.Provenance = cloneReaderJSONMap(in.Provenance)
	out.IndexConfig = cloneReaderJSONMap(in.IndexConfig)
	out.Checksums = maps.Clone(in.Checksums)
	out.Tables = slices.Clone(in.Tables)
	for i := range out.Tables {
		table := &out.Tables[i]
		table.Columns = slices.Clone(table.Columns)
		table.Indexes = slices.Clone(table.Indexes)
		for j := range table.Indexes {
			table.Indexes[j].Columns = slices.Clone(table.Indexes[j].Columns)
		}
	}
	return &out
}

func cloneReaderJSONMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for key, value := range in {
		out[key] = cloneReaderJSONValue(value)
	}
	return out
}

func cloneReaderJSONValue(value any) any {
	switch decoded := value.(type) {
	case map[string]any:
		return cloneReaderJSONMap(decoded)
	case []any:
		out := slices.Clone(decoded)
		for i := range out {
			out[i] = cloneReaderJSONValue(out[i])
		}
		return out
	default:
		return value
	}
}

// LookupMetadata returns one MBTiles metadata value by its standard name.
// Metadata is indexed separately from tiles, so callers do not need to scan
// the tile catalogue for ordinary fields such as format or bounds.
func (r *MBTilesReader) LookupMetadata(ctx context.Context, name string) (string, bool, error) {
	if r == nil || r.db == nil || r.manifest == nil {
		return "", false, errors.New("MBTiles reader is closed")
	}
	if err := checkContext(ctx); err != nil {
		return "", false, err
	}
	if name == "" {
		return "", false, errors.New("metadata name is empty")
	}
	var keyBuffer [128]byte
	key := storage.AppendCanonicalIndexValue(keyBuffer[:0], name)
	var value string
	found, err := r.metadataIndex.LookupUniqueColumn(key, 1, func(raw any) error {
		var ok bool
		value, ok = raw.(string)
		if !ok {
			return errors.New("metadata value has invalid type")
		}
		return nil
	})
	return value, found, err
}

// ScanMetadata streams the complete metadata table in the artifact's stable
// import order. Metadata is intentionally scanned through the paged table
// reader rather than collected from a query result: a serving application may
// copy this small set at open time without ever materializing its tile rows.
func (r *MBTilesReader) ScanMetadata(ctx context.Context, fn func(name, value string) error) error {
	if r == nil || r.db == nil || r.manifest == nil {
		return errors.New("MBTiles reader is closed")
	}
	if err := checkContext(ctx); err != nil {
		return err
	}
	if fn == nil {
		return errors.New("metadata callback is nil")
	}
	var callbackErr error
	handled, err := r.db.ScanRowsFast("default", "metadata", func(row []any) bool {
		if callbackErr != nil {
			return false
		}
		if err := checkContext(ctx); err != nil {
			callbackErr = err
			return false
		}
		if len(row) != 2 {
			callbackErr = fmt.Errorf("metadata row has %d columns", len(row))
			return false
		}
		name, nameOK := row[0].(string)
		value, valueOK := row[1].(string)
		if !nameOK || !valueOK || name == "" {
			callbackErr = errors.New("metadata row has invalid name or value")
			return false
		}
		callbackErr = fn(name, value)
		return callbackErr == nil
	})
	if err != nil {
		return err
	}
	if !handled {
		return errors.New("metadata table is not backed by a paged index")
	}
	return callbackErr
}

// PrepareMBTiles enables bounded coordinate lookups on a single-user
// normalized reader. The artifact has already passed the full open audit.
func (r *MBTilesReader) PrepareMBTiles(ctx context.Context, budget int) error {
	if r == nil || r.db == nil {
		return errors.New("MBTiles reader is closed")
	}
	if r.imageIndex == nil {
		return errors.New("tile directory requires a normalized artifact")
	}
	if err := checkContext(ctx); err != nil {
		return err
	}
	if r.directory != nil {
		return nil
	}
	rows := r.imageIndex.NewSequentialBytesLookup(1, false)
	defer rows.Close()
	dir, err := tileindex.Build(ctx, "default", r.tileIndex, &rows, budget)
	if err != nil {
		return err
	}
	r.directory = dir
	r.imageRows = r.imageIndex.NewSequentialBytesLookup(1, false)
	return nil
}

// LookupTile performs one exact TMS lookup. The returned BLOB is owned by the
// caller: the pager decoder has already copied it out of its page cache, so no
// second defensive payload copy is necessary here.
func (r *MBTilesReader) LookupTile(ctx context.Context, z, x, y int) ([]byte, bool, error) {
	var data []byte
	found, err := r.LookupTileFunc(ctx, z, x, y, func(tile []byte) error {
		data = tile
		return nil
	})
	return data, found, err
}

// HasTile checks the exact TMS tile locator without reading its BLOB.
func (r *MBTilesReader) HasTile(ctx context.Context, z, x, y int) (bool, error) {
	if r == nil || r.db == nil || r.manifest == nil {
		return false, errors.New("MBTiles reader is closed")
	}
	if err := checkContext(ctx); err != nil {
		return false, err
	}
	if err := validateTileCoordinate(z, x, y); err != nil {
		return false, err
	}
	if _, found, covered := r.directory.Find("default", z, x, y); covered {
		return found, nil
	}
	var keyBuffer [64]byte
	key := appendTileIndexKey(keyBuffer[:0], z, x, y)
	if r.manifest.Schema == MBTilesSchemaFlat {
		return r.tileIndex.ContainsUnique(key)
	}
	var imageKeyBuffer [128]byte
	imageKey, found, err := r.tileIndex.LookupUniqueTextKey(imageKeyBuffer[:0], key, 3)
	if err != nil || !found {
		return found, err
	}
	return r.imageIndex.ContainsUnique(imageKey)
}

// LookupTileFunc is the allocation-conscious exact lookup API. fn receives a
// caller-owned decoded payload and may retain it. Unlike LookupTile, it does
// not need an additional result slice or a second BLOB copy.
func (r *MBTilesReader) LookupTileFunc(ctx context.Context, z, x, y int, fn func(data []byte) error) (bool, error) {
	if r == nil || r.db == nil || r.manifest == nil {
		return false, errors.New("MBTiles reader is closed")
	}
	if err := checkContext(ctx); err != nil {
		return false, err
	}
	if err := validateTileCoordinate(z, x, y); err != nil {
		return false, err
	}
	if fn == nil {
		return false, errors.New("tile callback is nil")
	}
	if row, found, covered := r.directory.Find("default", z, x, y); covered {
		if !found {
			return false, nil
		}
		return r.imageRows.LookupRowID(row, fn)
	}
	var keyBuffer [64]byte
	key := appendTileIndexKey(keyBuffer[:0], z, x, y)
	if r.manifest.Schema == MBTilesSchemaFlat {
		return r.tileIndex.LookupUniqueBytesColumn(key, 3, fn)
	}
	var imageKeyBuffer [128]byte
	imageKey, found, err := r.tileIndex.LookupUniqueTextKey(imageKeyBuffer[:0], key, 3)
	if err != nil || !found {
		return found, err
	}
	return r.imageIndex.LookupUniqueBytesColumn(imageKey, 1, fn)
}

func appendTileIndexKey(dst []byte, z, x, y int) []byte {
	dst = storage.AppendCanonicalIndexInt(dst, int64(z))
	dst = storage.AppendCanonicalIndexInt(dst, int64(x))
	return storage.AppendCanonicalIndexInt(dst, int64(y))
}

// ScanTileRange streams a TMS rectangle in x/y order. Windows of at least
// three positions walk the ordered index, seeking past keys outside the Y
// interval before reading records. The callback may retain each payload and
// return false to stop the scan successfully.
func (r *MBTilesReader) ScanTileRange(ctx context.Context, z, xMin, xMax, yMin, yMax int, fn func(z, x, y int, data []byte) bool) error {
	if r == nil || r.db == nil || r.manifest == nil {
		return errors.New("MBTiles reader is closed")
	}
	if fn == nil {
		return errors.New("tile range callback is nil")
	}
	if xMin > xMax || yMin > yMax {
		return errors.New("invalid tile range")
	}
	if err := validateTileCoordinate(z, xMin, yMin); err != nil {
		return err
	}
	if err := validateTileCoordinate(z, xMax, yMax); err != nil {
		return err
	}
	// Up to two tiles can reuse the point path without setting up a cursor.
	if xMax-xMin+yMax-yMin <= 1 {
		for x := xMin; x <= xMax; x++ {
			for y := yMin; y <= yMax; y++ {
				keepGoing := true
				_, err := r.LookupTileFunc(ctx, z, x, y, func(data []byte) error {
					keepGoing = fn(z, x, y, data)
					return nil
				})
				if err != nil || !keepGoing {
					return err
				}
			}
		}
		return nil
	}
	if err := checkContext(ctx); err != nil {
		return err
	}
	var startBuffer, endBuffer, seekBuffer [64]byte
	start := appendTileIndexKey(startBuffer[:0], z, xMin, yMin)
	end := appendTileIndexKey(endBuffer[:0], z, xMax, yMax)
	var callbackErr error
	keepGoing := true
	var x, y int
	var coordinates [3]int64
	var imageLookup storage.SequentialIndexBytesLookup
	var imageKeyBuffer [128]byte
	kind := storage.BlobType
	if r.manifest.Schema == MBTilesSchemaNormalized {
		kind = storage.TextType
		imageLookup = r.imageIndex.NewSequentialBytesLookup(1, false)
		defer imageLookup.Close()
	}
	err := r.tileIndex.ScanIntegerPrefixPayloadsSeeking(start, end, coordinates[:], kind, func(key []byte) ([]byte, bool) {
		if callbackErr = checkContext(ctx); callbackErr != nil {
			return nil, true
		}
		zi, rest, okZ := storage.ReadCanonicalIndexInt(key)
		xi, rest, okX := storage.ReadCanonicalIndexInt(rest)
		yi, rest, okY := storage.ReadCanonicalIndexInt(rest)
		if !okZ || !okX || !okY || len(rest) != 0 || zi != int64(z) || xi < int64(xMin) || xi > int64(xMax) || yi < 0 || yi >= int64(1)<<z {
			callbackErr = errors.New("tile range index has invalid key")
			return nil, true
		}
		x, y = int(xi), int(yi)
		switch {
		case y < yMin:
			return appendTileIndexKey(seekBuffer[:0], z, x, yMin), false
		case y > yMax:
			return appendTileIndexKey(seekBuffer[:0], z, x+1, yMin), false
		default:
			return nil, false
		}
	}, func(payload []byte) (bool, error) {
		if coordinates != [3]int64{int64(z), int64(x), int64(y)} {
			return false, errors.New("tile range index key does not match its row")
		}
		if kind == storage.TextType {
			key := storage.AppendCanonicalIndexText(imageKeyBuffer[:0], payload)
			var tile []byte
			found, err := imageLookup.Lookup(key, func(data []byte) error {
				tile = data
				return nil
			})
			if err != nil {
				return false, err
			}
			if !found {
				return false, fmt.Errorf("image index has no row for tile_id %q", payload)
			}
			payload = tile
		}
		keepGoing = fn(z, x, y, payload)
		return keepGoing, nil
	})
	if err != nil {
		return err
	}
	if callbackErr != nil || !keepGoing {
		return callbackErr
	}
	return checkContext(ctx)
}

// Close releases the reader. Wait for in-flight lookups and scans before closing it.
func (r *MBTilesReader) Close() error {
	if r == nil || r.db == nil {
		return nil
	}
	if r.directory != nil {
		r.imageRows.Close()
		r.directory = nil
	}
	err := r.db.Close()
	r.db = nil
	return err
}
