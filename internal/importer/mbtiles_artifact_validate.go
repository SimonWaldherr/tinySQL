//go:build !js && !wasm && !baremetal

package importer

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type artifactValidationFingerprint struct {
	files       map[string]os.FileInfo
	directories map[string]os.FileInfo
	manifest    *MBTilesArtifactManifest // private decoded result of a complete audit
}

type artifactFileChangeTime struct{ seconds, nanoseconds int64 }

var artifactValidationCache = struct {
	sync.Mutex
	entries map[string]artifactValidationFingerprint
	pending map[string]chan struct{}
}{
	entries: make(map[string]artifactValidationFingerprint),
	pending: make(map[string]chan struct{}),
}

// beginArtifactValidation returns a completion channel when this caller must
// run the audit, or nil when the same files have already passed it.
func beginArtifactValidation(ctx context.Context, root string, fingerprint artifactValidationFingerprint) (chan struct{}, error) {
	for {
		if err := checkContext(ctx); err != nil {
			return nil, err
		}
		artifactValidationCache.Lock()
		pending := artifactValidationCache.pending[root]
		if pending == nil {
			if cached, ok := artifactValidationCache.entries[root]; ok && sameArtifactFingerprint(cached, fingerprint) {
				fingerprint.manifest = cached.manifest
				artifactValidationCache.entries[root] = fingerprint
				artifactValidationCache.Unlock()
				return nil, nil
			}
			pending = make(chan struct{})
			artifactValidationCache.pending[root] = pending
			artifactValidationCache.Unlock()
			return pending, nil
		}
		artifactValidationCache.Unlock()
		select {
		case <-pending:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func finishArtifactValidation(root string, pending chan struct{}, fingerprint artifactValidationFingerprint, passed bool) {
	artifactValidationCache.Lock()
	defer artifactValidationCache.Unlock()
	if passed {
		cacheArtifactFingerprintLocked(root, fingerprint)
	}
	delete(artifactValidationCache.pending, root)
	close(pending)
}

func rememberPublishedArtifact(root string, fingerprint artifactValidationFingerprint) {
	artifactValidationCache.Lock()
	defer artifactValidationCache.Unlock()
	cacheArtifactFingerprintLocked(filepath.Clean(root), fingerprint)
}

// cacheArtifactFingerprintLocked keeps at most 128 audited paths, including
// archives built by a long-running importer.
func cacheArtifactFingerprintLocked(root string, fingerprint artifactValidationFingerprint) {
	if _, exists := artifactValidationCache.entries[root]; !exists && len(artifactValidationCache.entries) >= 128 {
		for path := range artifactValidationCache.entries {
			delete(artifactValidationCache.entries, path)
			break
		}
	}
	artifactValidationCache.entries[root] = fingerprint
}

// Validation streams tables and indexes and therefore does not benefit from
// the larger interactive-reader cache. Keep first-open RSS bounded even for
// multi-gigabyte artifacts.
const artifactValidationMemoryBytes int64 = 32 << 20

const parallelArtifactAuditMinBytes int64 = 16 << 20

// The path cache can hold 128 inventories. Bound the encoded size of each
// retained manifest so large provenance records stay caller-local.
const maxCachedArtifactManifestBytes int64 = 16 << 10

type artifactValidationMode uint8

const (
	auditPrivateBuild artifactValidationMode = iota
	auditPublishedArtifact
	auditTileReader
)

func ValidateMBTilesArtifact(ctx context.Context, artifactPath string) (*MBTilesArtifactManifest, error) {
	return validateArtifact(ctx, artifactPath, auditPublishedArtifact)
}

func OpenMBTilesArtifact(ctx context.Context, artifactPath string, maxMemoryBytes int64) (*storage.DB, *MBTilesArtifactManifest, error) {
	manifest, err := ValidateMBTilesArtifact(ctx, artifactPath)
	if err != nil {
		return nil, nil, err
	}
	db, err := openArtifactDatabase(artifactPath, maxMemoryBytes)
	if err != nil {
		return nil, nil, err
	}
	return db, manifest, nil
}

func openArtifactDatabase(artifactPath string, maxMemoryBytes int64) (*storage.DB, error) {
	if maxMemoryBytes <= 0 {
		maxMemoryBytes = defaultArtifactMaxMemoryBytes
	}
	db, err := storage.OpenDB(storage.StorageConfig{Mode: storage.ModePagedIndex, Path: filepath.Join(artifactPath, "database"), MaxMemoryBytes: maxMemoryBytes, ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("open validated MBTiles artifact: %w", err)
	}
	return db, nil
}

// Tile readers may share an audited manifest. When the result would leave
// the reader, hand out a copy only if the cache shares that result.
func validateArtifact(ctx context.Context, root string, mode artifactValidationMode) (result *MBTilesArtifactManifest, err error) {
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	root = filepath.Clean(root)
	requireComplete := mode != auditPrivateBuild
	if requireComplete {
		if manifest := cachedArtifactManifest(root); manifest != nil {
			if err := checkContext(ctx); err != nil {
				return nil, err
			}
			if mode == auditPublishedArtifact {
				return cloneReaderManifest(manifest), nil
			}
			return manifest, nil
		}
		if info, err := os.Stat(filepath.Join(root, "COMPLETE")); err != nil || !info.Mode().IsRegular() || info.Size() != 0 {
			return nil, errors.New("artifact is not complete")
		}
	}
	for _, dir := range []string{"database", "indexes"} {
		info, err := os.Stat(filepath.Join(root, dir))
		if err != nil || !info.IsDir() {
			return nil, fmt.Errorf("artifact directory %s is missing", dir)
		}
	}
	manifestBytes, err := os.ReadFile(filepath.Join(root, "manifest.json"))
	if err != nil {
		return nil, fmt.Errorf("read manifest: %w", err)
	}
	var manifest MBTilesArtifactManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return nil, fmt.Errorf("decode manifest: %w", err)
	}
	if manifest.FormatVersion != mbtilesArtifactFormatVersion {
		return nil, fmt.Errorf("unsupported artifact format version %d", manifest.FormatVersion)
	}
	if manifest.Schema != MBTilesSchemaFlat && manifest.Schema != MBTilesSchemaNormalized {
		return nil, fmt.Errorf("invalid artifact schema %q", manifest.Schema)
	}
	if len(manifest.Tables) == 0 {
		return nil, errors.New("manifest contains no tables")
	}
	var fingerprint artifactValidationFingerprint
	if requireComplete {
		artifactValidationCache.Lock()
		cached := artifactValidationCache.entries[root]
		artifactValidationCache.Unlock()
		if cached.matchesKnownPaths(root) {
			fingerprint = cached
		} else {
			fingerprint, err = artifactFingerprint(root)
			if err != nil {
				return nil, err
			}
		}
		// Share a complete audit among readers of the same artifact. An
		// independent tileset can finish even while this one is being audited.
		pending, beginErr := beginArtifactValidation(ctx, root, fingerprint)
		if beginErr != nil {
			return nil, beginErr
		}
		if pending == nil {
			return &manifest, nil
		}
		defer func() {
			passed := err == nil && result != nil
			if passed {
				fingerprint.retainManifest(result)
				if fingerprint.manifest != nil && mode == auditPublishedArtifact {
					result = cloneReaderManifest(result)
				}
			}
			finishArtifactValidation(root, pending, fingerprint, passed)
		}()
	}
	if err := auditArtifactFiles(ctx, root, manifest, manifestBytes); err != nil {
		return nil, err
	}
	return &manifest, nil
}

func auditArtifactFiles(ctx context.Context, root string, manifest MBTilesArtifactManifest, manifestBytes []byte) error {
	var pagePath string
	var pageInfo os.FileInfo
	if runtime.GOMAXPROCS(0) > 1 {
		pagePath = filepath.Join(root, "database", "tinysql.pages")
		if info, err := os.Stat(pagePath); err == nil && info.Mode().IsRegular() && info.Size() >= parallelArtifactAuditMinBytes {
			pageInfo = info
		}
	}
	if pageInfo == nil {
		if err := verifyArtifactChecksums(ctx, root, manifest, manifestBytes); err != nil {
			return err
		}
		return verifyArtifactContents(ctx, root, manifest)
	}

	// The raw SHA-256 pass and the logical pager audit share no buffers.
	// Join both before accepting the archive or publishing its fingerprint.
	auditCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	checksums := make(chan error, 1)
	go func() {
		err := verifyArtifactChecksums(auditCtx, root, manifest, manifestBytes)
		if err != nil {
			cancel()
		}
		checksums <- err
	}()
	contentErr := verifyArtifactContents(auditCtx, root, manifest)
	if err := <-checksums; err != nil {
		// Report the checksum failure that stopped the logical audit.
		return err
	}
	if contentErr != nil {
		return contentErr
	}
	if info, err := os.Stat(pagePath); err != nil || !sameArtifactFileInfo(pageInfo, info, false) {
		return errors.New("artifact page file changed during validation")
	}
	return checkContext(ctx)
}

func verifyArtifactContents(ctx context.Context, root string, manifest MBTilesArtifactManifest) (err error) {
	if err := checkContext(ctx); err != nil {
		return err
	}
	indexConfig, err := os.ReadFile(filepath.Join(root, "indexes", "config.json"))
	if err != nil {
		return fmt.Errorf("read index configuration: %w", err)
	}
	var config map[string]any
	if err := json.Unmarshal(indexConfig, &config); err != nil {
		return fmt.Errorf("decode index configuration: %w", err)
	}
	if coordinate, _ := config["coordinate_system"].(string); coordinate != "TMS" {
		return errors.New("artifact does not declare TMS coordinates")
	}
	db, err := storage.OpenDB(storage.StorageConfig{Mode: storage.ModePagedIndex, Path: filepath.Join(root, "database"), MaxMemoryBytes: artifactValidationMemoryBytes, ReadOnly: true})
	if err != nil {
		return fmt.Errorf("open artifact database for validation: %w", err)
	}
	defer errutil.Close(db, &err, "close artifact validation database")
	tableRows := make(map[string]int64, len(manifest.Tables))
	for _, table := range manifest.Tables {
		if err := validateArtifactTable(ctx, db, table); err != nil {
			return err
		}
		tableRows[table.Name] = table.Rows
	}
	metadataDigest, err := validateArtifactMetadata(ctx, db, tableRows["metadata"])
	if err != nil {
		return err
	}
	if expected, _ := manifest.IndexConfig["metadata_digest_sha256"].(string); expected != "" && expected != metadataDigest {
		return fmt.Errorf("metadata digest mismatch: got %s want %s", metadataDigest, expected)
	}
	digest, err := validateArtifactTiles(ctx, db, manifest.Schema, tableRows)
	if err != nil {
		return err
	}
	if manifest.Schema == MBTilesSchemaNormalized {
		if err := validateArtifactImages(ctx, db, tableRows["images"]); err != nil {
			return err
		}
	}
	if expected, _ := manifest.IndexConfig["tile_digest_sha256"].(string); expected != "" && expected != digest {
		return fmt.Errorf("tile digest mismatch: got %s want %s", digest, expected)
	}
	return nil
}

func cachedArtifactManifest(root string) *MBTilesArtifactManifest {
	artifactValidationCache.Lock()
	cached := artifactValidationCache.entries[root]
	pending := artifactValidationCache.pending[root]
	artifactValidationCache.Unlock()
	if cached.manifest == nil || pending != nil || !cached.matchesKnownPaths(root) {
		return nil
	}
	// An audit or publication may have replaced the entry during the stat
	// calls. Use the private result only while it is still the accepted one.
	artifactValidationCache.Lock()
	defer artifactValidationCache.Unlock()
	if artifactValidationCache.pending[root] == nil && artifactValidationCache.entries[root].manifest == cached.manifest {
		return cached.manifest
	}
	return nil
}

func (fingerprint *artifactValidationFingerprint) retainManifest(manifest *MBTilesArtifactManifest) {
	info := fingerprint.files["manifest.json"]
	complete := fingerprint.files["COMPLETE"]
	if info == nil || info.Size() > maxCachedArtifactManifestBytes || complete == nil || complete.Size() != 0 ||
		fingerprint.directories["database"] == nil || fingerprint.directories["indexes"] == nil {
		return
	}
	if stamp, ok := artifactChangeTime(info); !ok || stamp.nanoseconds == 0 {
		return
	}
	for name := range manifest.Checksums {
		if fingerprint.files[name] == nil {
			return
		}
	}
	fingerprint.manifest = manifest
}

func artifactFingerprint(root string) (artifactValidationFingerprint, error) {
	fingerprint := artifactValidationFingerprint{
		files:       make(map[string]os.FileInfo, 6),
		directories: make(map[string]os.FileInfo, 2),
	}
	for _, name := range [...]string{"COMPLETE", "manifest.json", "checksums.sha256"} {
		info, err := os.Stat(filepath.Join(root, name))
		if err != nil {
			return artifactValidationFingerprint{}, fmt.Errorf("stat artifact file %s: %w", name, err)
		}
		if !info.Mode().IsRegular() {
			return artifactValidationFingerprint{}, fmt.Errorf("artifact file %s is not regular", name)
		}
		fingerprint.files[name] = info
	}
	if err := walkArtifactDataTree(root, func(name string, info os.FileInfo) {
		if !info.IsDir() {
			fingerprint.files[name] = info
			return
		}
		if len(fingerprint.directories) == 32 {
			// Archive trees beyond the small inventory use a fresh walk.
			fingerprint.directories = nil
		}
		if fingerprint.directories != nil {
			fingerprint.directories[name] = info
		}
	}); err != nil {
		return artifactValidationFingerprint{}, err
	}
	return fingerprint, nil
}

// Match known names without enumerating directories again when the OS can
// compare their change times. Check every nested directory so a new regular
// file still triggers a full walk, even if its parent mtime was restored.
func (fingerprint artifactValidationFingerprint) matchesKnownPaths(root string) bool {
	if fingerprint.directories["database"] == nil || fingerprint.directories["indexes"] == nil {
		return false
	}
	for name, old := range fingerprint.directories {
		if stamp, ok := artifactChangeTime(old); !ok || stamp.nanoseconds == 0 {
			return false
		}
		info, err := os.Lstat(filepath.Join(root, name))
		if err != nil || !sameArtifactFileInfo(old, info, true) {
			return false
		}
	}
	for name, old := range fingerprint.files {
		info, err := os.Stat(filepath.Join(root, name))
		if err != nil || !sameArtifactFileInfo(old, info, true) {
			return false
		}
	}
	return true
}

func sameArtifactFingerprint(a, b artifactValidationFingerprint) bool {
	if len(a.files) != len(b.files) {
		return false
	}
	for name, af := range a.files {
		bf, ok := b.files[name]
		if !ok || !sameArtifactFileInfo(af, bf, false) {
			return false
		}
	}
	return true
}

func sameArtifactFileInfo(a, b os.FileInfo, requireChangeTime bool) bool {
	if !os.SameFile(a, b) || a.Mode() != b.Mode() || a.Size() != b.Size() || !a.ModTime().Equal(b.ModTime()) {
		return false
	}
	before, beforeOK := artifactChangeTime(a)
	after, afterOK := artifactChangeTime(b)
	if beforeOK && afterOK {
		return before == after && (!requireChangeTime || before.nanoseconds != 0)
	}
	return !requireChangeTime
}

func validateArtifactImages(ctx context.Context, db *storage.DB, expectedRows int64) error {
	index, found, err := db.LocatePagedIndex("default", "images", "images_tile_id")
	if err != nil || !found {
		return fmt.Errorf("validate images: locate image index: found=%v err=%v", found, err)
	}
	var key []byte
	count, err := index.VerifyUniqueTextBlobRows(func(id []byte) ([]byte, error) {
		if err := checkContext(ctx); err != nil {
			return nil, err
		}
		key = storage.AppendCanonicalIndexText(key[:0], id)
		return key, nil
	})
	if err != nil {
		return fmt.Errorf("validate images: %w", err)
	}
	if count != expectedRows {
		return fmt.Errorf("validate images: row count %d want %d", count, expectedRows)
	}
	return nil
}

func verifyArtifactChecksums(ctx context.Context, root string, manifest MBTilesArtifactManifest, manifestBytes []byte) error {
	b, err := os.ReadFile(filepath.Join(root, "checksums.sha256"))
	if err != nil {
		return fmt.Errorf("read checksums: %w", err)
	}
	listed := make(map[string]string)
	scanner := bufio.NewScanner(bytes.NewReader(b))
	for scanner.Scan() {
		var sum, name string
		if _, err := fmt.Sscanf(scanner.Text(), "%64s  %s", &sum, &name); err != nil || len(sum) != 64 {
			return fmt.Errorf("invalid checksum line %q", scanner.Text())
		}
		if strings.ContainsRune(name, '\\') || path.Clean(name) != name || filepath.IsAbs(name) || name == "checksums.sha256" || name == "COMPLETE" {
			return fmt.Errorf("invalid checksum path %q", name)
		}
		listed[name] = sum
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if got := checksumBytes(manifestBytes); listed["manifest.json"] != got {
		return fmt.Errorf("manifest checksum mismatch")
	}
	buffer := make([]byte, artifactChecksumBufferSize)
	for name, expected := range listed {
		got, err := checksumFileContext(ctx, filepath.Join(root, name), buffer)
		if err != nil {
			return fmt.Errorf("checksum file %s: %w", name, err)
		}
		if got != expected {
			return fmt.Errorf("checksum mismatch for %s", name)
		}
		if name != "manifest.json" && manifest.Checksums[name] != expected {
			return fmt.Errorf("manifest does not agree with checksum file for %s", name)
		}
	}
	for name, expected := range manifest.Checksums {
		if listed[name] != expected {
			return fmt.Errorf("manifest checksum %s is missing or different", name)
		}
	}
	names, err := artifactDataFileNames(root)
	if err != nil {
		return err
	}
	for _, name := range names {
		if _, ok := listed[name]; !ok {
			return fmt.Errorf("artifact data file %s is not checksummed", name)
		}
	}
	return nil
}

func checksumBytes(data []byte) string { h := sha256.Sum256(data); return hex.EncodeToString(h[:]) }

func validateArtifactTable(ctx context.Context, db *storage.DB, want MBTilesArtifactTable) error {
	meta, ok, err := db.PagedIndexMetadata("default", want.Name)
	if err != nil || !ok || meta == nil {
		return fmt.Errorf("manifest table %s is missing", want.Name)
	}
	if len(meta.Cols) != len(want.Columns) {
		return fmt.Errorf("table %s column count mismatch", want.Name)
	}
	for i, col := range want.Columns {
		if meta.Cols[i].Name != col {
			return fmt.Errorf("table %s column %d mismatch", want.Name, i)
		}
	}
	for _, index := range want.Indexes {
		physical := meta.Indexes[index.Name]
		if physical == nil || physical.Unique != index.Unique || !sameStrings(physical.Columns, index.Columns) {
			return fmt.Errorf("table %s index %s mismatch", want.Name, index.Name)
		}
	}
	return nil
}

func validateArtifactMetadata(ctx context.Context, db *storage.DB, expectedRows int64) (string, error) {
	index, found, err := db.LocatePagedIndex("default", "metadata", "metadata_name")
	if err != nil || !found {
		return "", fmt.Errorf("validate metadata: locate metadata index: found=%v err=%v", found, err)
	}
	h := sha256.New()
	var key []byte
	count, err := index.VerifyUniqueRows(func(row []any) ([]byte, error) {
		if err := checkContext(ctx); err != nil {
			return nil, err
		}
		if len(row) != 2 {
			return nil, errors.New("metadata row has wrong arity")
		}
		name, ok1 := row[0].(string)
		value, ok2 := row[1].(string)
		if !ok1 || !ok2 {
			return nil, errors.New("metadata row has wrong types")
		}
		hashMetadata(h, name, value)
		key = storage.AppendCanonicalIndexValue(key[:0], name)
		return key, nil
	})
	if err != nil {
		return "", fmt.Errorf("validate metadata: %w", err)
	}
	if count != expectedRows {
		return "", fmt.Errorf("validate metadata: row count %d want %d", count, expectedRows)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func validateArtifactTiles(ctx context.Context, db *storage.DB, schema MBTilesArtifactSchema, expectedRows map[string]int64) (string, error) {
	table, index := "tiles", "tiles_zxy"
	kind := storage.BlobType
	var lookupImage func([]byte, func([]byte) error) (bool, error)
	if schema == MBTilesSchemaNormalized {
		table, index = "map", "map_zxy"
		kind = storage.TextType
		imageIndex, found, err := db.LocatePagedIndex("default", "images", "images_tile_id")
		if err != nil || !found {
			return "", fmt.Errorf("validate tiles: locate image index: found=%v err=%v", found, err)
		}
		var release func()
		lookupImage, release = imageIndex.NewSequentialBytesLookup(1, true)
		defer release()
	}
	tileIndex, found, err := db.LocatePagedIndex("default", table, index)
	if err != nil || !found {
		return "", fmt.Errorf("validate tiles: locate %s index: found=%v err=%v", table, found, err)
	}
	digest := newArtifactTileDigest()
	var keyBuffer [64]byte
	var imageKey []byte
	var coordinates [3]int64
	var imageZ, imageX, imageY int
	// Each image lookup invokes its visitor before returning. Reuse the
	// visitor across rows so the audit does not allocate it per map entry.
	hashImage := func(data []byte) error {
		digest.add(imageZ, imageX, imageY, data)
		return nil
	}
	count, err := tileIndex.VerifyUniqueIntegerPrefixPayloads(coordinates[:], kind, func(payload []byte) ([]byte, error) {
		if err := checkContext(ctx); err != nil {
			return nil, err
		}
		z, x, y := int(coordinates[0]), int(coordinates[1]), int(coordinates[2])
		if coordinates != [3]int64{int64(z), int64(x), int64(y)} {
			return nil, fmt.Errorf("%s row has out-of-range coordinates", table)
		}
		if err := validateTileCoordinate(z, x, y); err != nil {
			return nil, err
		}
		if lookupImage == nil {
			digest.add(z, x, y, payload)
		} else {
			imageKey = storage.AppendCanonicalIndexText(imageKey[:0], payload)
			imageZ, imageX, imageY = z, x, y
			found, err := lookupImage(imageKey, hashImage)
			if err != nil {
				return nil, fmt.Errorf("look up tile_id %q: %w", payload, err)
			}
			if !found {
				return nil, fmt.Errorf("image index incomplete for tile_id %q", payload)
			}
		}
		return appendTileIndexKey(keyBuffer[:0], z, x, y), nil
	})
	if err != nil {
		return "", fmt.Errorf("validate %s: %w", table, err)
	}
	if count != expectedRows[table] {
		return "", fmt.Errorf("validate %s: row count %d want %d", table, count, expectedRows[table])
	}
	return digest.sumHex(), nil
}

func artifactInt(value any) (int, bool) {
	switch v := value.(type) {
	case int:
		return v, true
	case int64:
		return int(v), int64(int(v)) == v
	case int32:
		return int(v), true
	case float64:
		return int(v), v == float64(int(v))
	default:
		return 0, false
	}
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
