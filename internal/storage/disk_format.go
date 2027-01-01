// The on-disk representation of a database: the serializable forms of columns,
// tables and the system catalog, and the conversions to and from them. This is
// the format compatibility surface, so a change here changes what older files
// mean.
package storage

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
)

type diskColumn struct {
	Name             string
	Type             ColType
	DeclaredType     string
	StrictJSON       bool
	AutoIncrement    bool
	Affinity         SQLiteAffinity
	NotNull          bool
	DefaultTimestamp bool
	HasDefault       bool
	DefaultValue     any
	Constraint       ConstraintType
	ForeignKey       *ForeignKeyRef
	PointerTable     string
}

type diskBSONCell struct {
	Row, Column int
	Type        byte
	Raw         []byte
}

type diskTable struct {
	BSONCells []diskBSONCell `json:",omitempty"`

	Tenant            string
	Name              string
	Cols              []diskColumn
	Rows              [][]any // JSON columns stored as strings
	IsTemp            bool
	CheckConstraints  []CheckConstraint
	Version           int
	StructVersion     int
	AutoIncrementLast int64
	Indexes           map[string]*SecondaryIndex
	FTSIndexes        map[string]*FTSIndex
	VectorIndexes     map[string]*VectorIndex
	Stats             *TableStats
}

type diskCatalog struct {
	Tables       []*CatalogTable
	Columns      map[string][]CatalogColumn
	Views        []*CatalogView
	MViews       []*CatalogMaterializedView
	Dependencies []CatalogDependency
	Indexes      []*CatalogIndex
	Funcs        []*CatalogFunction
	Jobs         []*CatalogJob
	JobRuns      []*CatalogJobHistory
	NextRun      int64
	Triggers     []*CatalogTrigger
	// RBAC carries the users/roles/grants. It must be part of every catalog
	// snapshot, not just the persisted ones: diskCatalog is also the in-memory
	// rollback form used by StatementSnapshot, so omitting RBAC here silently
	// dropped every user on any failed statement — and because enforcement is
	// opt-in via HasUsers, dropping the last user turns authorization OFF
	// instead of denying access. A nil value means "no RBAC state in this
	// snapshot" (older files), which decodes to an empty, disabled-by-default
	// rbacState exactly as before.
	RBAC *diskRBAC
}

// diskRBAC is the serializable form of rbacState. Passwords are stored as the
// same bcrypt hashes rbacState holds in memory; nothing is decrypted or
// re-hashed by a round trip.
type diskRBAC struct {
	Users    []CatalogUser
	Roles    []CatalogRole
	Disabled bool
}

// rbacToDisk snapshots the RBAC state. The returned value shares no memory
// with c, so a later mutation cannot reach back into a snapshot.
func rbacToDisk(r *rbacState) *diskRBAC {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := &diskRBAC{
		Users:    make([]CatalogUser, 0, len(r.users)),
		Roles:    make([]CatalogRole, 0, len(r.roles)),
		Disabled: r.disabled,
	}
	for _, u := range r.users {
		if u == nil {
			continue
		}
		cp := *u
		cp.Roles = append([]string(nil), u.Roles...)
		out.Users = append(out.Users, cp)
	}
	for _, role := range r.roles {
		if role == nil {
			continue
		}
		cp := *role
		cp.Grants = append([]Grant(nil), role.Grants...)
		out.Roles = append(out.Roles, cp)
	}
	slices.SortFunc(out.Users, func(a, b CatalogUser) int { return cmp.Compare(a.Name, b.Name) })
	slices.SortFunc(out.Roles, func(a, b CatalogRole) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

// diskToRBAC rebuilds rbacState from a snapshot. A nil snapshot yields a
// fresh, empty state so pre-RBAC catalog files keep loading unchanged.
func diskToRBAC(d *diskRBAC) *rbacState {
	r := newRBACState()
	if d == nil {
		return r
	}
	r.disabled = d.Disabled
	for i := range d.Users {
		cp := d.Users[i]
		cp.Roles = append([]string(nil), d.Users[i].Roles...)
		r.users[strings.ToLower(cp.Name)] = &cp
	}
	for i := range d.Roles {
		cp := d.Roles[i]
		cp.Grants = append([]Grant(nil), d.Roles[i].Grants...)
		r.roles[strings.ToLower(cp.Name)] = &cp
	}
	return r
}

// Copy the records into a single backing array while retaining the pointer
// slice used by the disk format. Callers must detach nested mutable fields.
func copyCatalogRecords[T any](src map[string]*T) []*T {
	records := make([]T, len(src))
	out := make([]*T, 0, len(src))
	for _, v := range src {
		i := len(out)
		records[i] = *v
		out = append(out, &records[i])
	}
	return out
}

func catalogToDisk(c *CatalogManager) diskCatalog {
	if c == nil {
		return diskCatalog{Columns: make(map[string][]CatalogColumn), NextRun: 1}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()

	dc := diskCatalog{
		Tables:       copyCatalogRecords(c.tables),
		Columns:      make(map[string][]CatalogColumn, len(c.columns)),
		Views:        copyCatalogRecords(c.views),
		MViews:       copyCatalogRecords(c.mviews),
		Dependencies: make([]CatalogDependency, 0),
		Indexes:      copyCatalogRecords(c.indexes),
		Funcs:        copyCatalogRecords(c.funcs),
		Jobs:         copyCatalogRecords(c.jobs),
		JobRuns:      make([]*CatalogJobHistory, 0, len(c.jobRuns)),
		NextRun:      c.nextRun,
		Triggers:     copyCatalogRecords(c.triggers),
	}
	if dc.NextRun == 0 {
		dc.NextRun = 1
	}
	for k, cols := range c.columns {
		cp := make([]CatalogColumn, len(cols))
		copy(cp, cols)
		dc.Columns[k] = cp
	}
	for _, deps := range c.dependencies {
		dc.Dependencies = append(dc.Dependencies, deps...)
	}
	for _, idx := range dc.Indexes {
		idx.Columns = append([]string(nil), idx.Columns...)
	}
	for _, f := range dc.Funcs {
		f.ArgTypes = append([]string(nil), f.ArgTypes...)
	}
	for _, run := range c.jobRuns {
		cp := *run
		dc.JobRuns = append(dc.JobRuns, &cp)
	}
	dc.RBAC = rbacToDisk(c.rbac)
	sortDiskCatalog(&dc)
	return dc
}

// sortDiskCatalog puts every slice in a deterministic order. The slices are
// built by ranging over maps, so without this the same catalog encodes
// differently on each call — which makes two snapshots of identical content
// compare unequal (see CatalogSnapshot.Equal, used to decide whether a
// transaction really changed the catalog) and makes checkpoint files differ
// byte-for-byte between runs of the same data.
func sortDiskCatalog(dc *diskCatalog) {
	slices.SortFunc(dc.Tables, func(a, b *CatalogTable) int {
		return cmp.Or(cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Name, b.Name))
	})
	slices.SortFunc(dc.Views, func(a, b *CatalogView) int {
		return cmp.Or(cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Name, b.Name))
	})
	slices.SortFunc(dc.MViews, func(a, b *CatalogMaterializedView) int {
		return cmp.Or(cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Name, b.Name))
	})
	slices.SortFunc(dc.Dependencies, func(a, b CatalogDependency) int {
		return cmp.Or(
			cmp.Compare(a.Schema, b.Schema),
			cmp.Compare(a.ObjectName, b.ObjectName),
			cmp.Compare(a.DependsOnSchema, b.DependsOnSchema),
			cmp.Compare(a.DependsOnName, b.DependsOnName),
			cmp.Compare(a.DependencyType, b.DependencyType),
		)
	})
	slices.SortFunc(dc.Indexes, func(a, b *CatalogIndex) int {
		return cmp.Or(cmp.Compare(a.Tenant, b.Tenant), cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Name, b.Name))
	})
	slices.SortFunc(dc.Funcs, func(a, b *CatalogFunction) int {
		return cmp.Or(cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Name, b.Name))
	})
	slices.SortFunc(dc.Jobs, func(a, b *CatalogJob) int { return cmp.Compare(a.Name, b.Name) })
	slices.SortFunc(dc.Triggers, func(a, b *CatalogTrigger) int { return cmp.Compare(a.Name, b.Name) })
}

// CatalogSnapshot is an opaque, comparable copy of a catalog's contents. It
// exists so the SQL driver can tell "this transaction created a view" from
// "this transaction ran an INSERT that happened to touch catalog bookkeeping",
// which a revision counter alone cannot distinguish.
type CatalogSnapshot struct {
	dc     diskCatalog
	schema *catalogSchema // populated for immutable BEGIN images
}

// SnapshotCatalog copies this database's catalog contents for later comparison.
func (db *DB) SnapshotCatalog() CatalogSnapshot {
	if db == nil {
		return CatalogSnapshot{dc: catalogToDisk(nil)}
	}
	return CatalogSnapshot{dc: catalogToDisk(db.Catalog())}
}

// BeginCatalogSnapshot returns the catalog contents an active transaction
// snapshot started with, without building the image a second time. Ordinary
// databases, deep clones and promoted snapshots get their current catalog.
func (db *DB) BeginCatalogSnapshot() CatalogSnapshot {
	if db != nil && db.IsShadow() {
		if begin := db.beginCatalog.Load(); begin != nil {
			return *begin
		}
	}
	return db.SnapshotCatalog()
}

// Equal reports whether two snapshots hold the same catalog contents.
func (s CatalogSnapshot) Equal(other CatalogSnapshot) bool {
	return reflect.DeepEqual(s.dc, other.dc)
}

func diskToCatalog(dc diskCatalog) *CatalogManager {
	return decodeCatalog(dc, nil)
}

func groupCatalogDependencies(dependencies []CatalogDependency) map[string][]CatalogDependency {
	byObject := make(map[string][]CatalogDependency)
	for _, dep := range dependencies {
		key := dep.Schema + "." + dep.ObjectName
		byObject[key] = append(byObject[key], dep)
	}
	return byObject
}

func decodeCatalog(dc diskCatalog, schema *catalogSchema) *CatalogManager {
	var c *CatalogManager
	rbac := diskToRBAC(dc.RBAC)
	if schema != nil {
		c = newCatalogManager(*schema, rbac)
		c.schemaShared = true
	} else {
		c = newCatalogManager(catalogSchema{
			tables:       make(map[string]*CatalogTable, len(dc.Tables)),
			columns:      make(map[string][]CatalogColumn, len(dc.Columns)),
			views:        make(map[string]*CatalogView, len(dc.Views)),
			dependencies: groupCatalogDependencies(dc.Dependencies),
		}, rbac)
		for _, t := range dc.Tables {
			if t == nil {
				continue
			}
			cp := *t
			c.tables[cp.Schema+"."+cp.Name] = &cp
		}
		for k, cols := range dc.Columns {
			cp := make([]CatalogColumn, len(cols))
			copy(cp, cols)
			c.columns[k] = cp
		}
		for _, v := range dc.Views {
			if v == nil {
				continue
			}
			cp := *v
			c.views[cp.Schema+"."+cp.Name] = &cp
		}
	}
	for _, mv := range dc.MViews {
		if mv == nil {
			continue
		}
		cp := *mv
		c.mviews[cp.Schema+"."+cp.Name] = &cp
	}
	for _, idx := range dc.Indexes {
		if idx == nil {
			continue
		}
		cp := *idx
		cp.Columns = append([]string(nil), idx.Columns...)
		if cp.Tenant == "" {
			// Snapshots created before tenant-scoped index metadata cannot
			// identify the owning tenant. Preserve them for administrative
			// inspection, but do not expose them to a tenant by guessing.
			c.indexes[legacyCatalogIndexKey(cp.Schema, cp.Name)] = &cp
			continue
		}
		cp.Tenant = normalizeCatalogTenant(cp.Tenant)
		c.indexes[catalogIndexKey(cp.Tenant, cp.Schema, cp.Name)] = &cp
	}
	for _, f := range dc.Funcs {
		if f == nil {
			continue
		}
		cp := *f
		if f.ArgTypes != nil {
			cp.ArgTypes = append([]string(nil), f.ArgTypes...)
		}
		c.funcs[cp.Schema+"."+cp.Name] = &cp
	}
	for _, j := range dc.Jobs {
		if j == nil {
			continue
		}
		cp := *j
		c.jobs[cp.Name] = &cp
	}
	for _, run := range dc.JobRuns {
		if run == nil {
			continue
		}
		cp := *run
		c.jobRuns = append(c.jobRuns, &cp)
		if cp.RunID >= c.nextRun {
			c.nextRun = cp.RunID + 1
		}
	}
	if dc.NextRun > c.nextRun {
		c.nextRun = dc.NextRun
	}
	if c.nextRun == 0 {
		c.nextRun = 1
	}
	for _, t := range dc.Triggers {
		if t == nil {
			continue
		}
		cp := *t
		c.triggers[cp.Name] = &cp
		c.addTriggerEventLocked(&cp)
	}
	return c
}

func (db *DB) backendCatalogPath() (string, bool) {
	if db == nil || db.config == nil || db.config.Path == "" {
		return "", false
	}
	switch db.storageMode {
	case ModeDisk, ModeHybrid, ModeIndex, ModeJSON:
		return filepath.Join(db.config.Path, ".catalog.gob"), true
	case ModeSQLite:
		// Path is the .sqlite file itself, not a directory, so the catalog
		// sidecar sits next to it rather than inside it.
		return db.config.Path + ".catalog.gob", true
	default:
		return "", false
	}
}

// The header keeps encrypted catalogs distinguishable from legacy GOB files
// and authenticates the envelope type and version as GCM additional data.
const (
	catalogCipherMagic  = "\xfbtinySQL.catalog"
	catalogCipherHeader = catalogCipherMagic + "\x01"
)

func (db *DB) backendCatalogEncryptor() *Encryptor {
	switch backend := db.backend.(type) {
	case *DiskBackend:
		return backend.fileConfig().encryptor
	case *HybridBackend:
		return backend.Disk().fileConfig().encryptor
	default:
		return nil
	}
}

func (db *DB) loadBackendCatalog() error {
	path, ok := db.backendCatalogPath()
	if !ok {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer func() { _ = f.Close() }()

	br := bufio.NewReader(f)
	var r io.Reader = br
	prefix, _ := br.Peek(len(catalogCipherHeader))
	encrypted := bytes.HasPrefix(prefix, []byte(catalogCipherMagic))
	if encrypted {
		if !bytes.Equal(prefix, []byte(catalogCipherHeader)) {
			return errors.New("unsupported encrypted backend catalog format")
		}
		encryptor := db.backendCatalogEncryptor()
		if encryptor == nil {
			return errors.New("encrypted backend catalog requires EncryptionKey")
		}
		if _, err := br.Discard(len(catalogCipherHeader)); err != nil {
			return err
		}
		blob, err := io.ReadAll(br)
		if err != nil {
			return err
		}
		plaintext, err := encryptor.openInPlace(blob, []byte(catalogCipherHeader))
		if err != nil {
			return fmt.Errorf("decrypt backend catalog: %w", err)
		}
		r = bytes.NewReader(plaintext)
	}
	var dc diskCatalog
	if err := gob.NewDecoder(r).Decode(&dc); err != nil {
		if !encrypted && errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	db.setCatalog(diskToCatalog(dc))
	return nil
}

func (db *DB) saveBackendCatalog() error {
	if db.IsReadOnly() {
		return nil
	}
	path, ok := db.backendCatalogPath()
	if !ok {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	// The image is taken inside the file lock, so of two concurrent writers the
	// one that writes last also has the newer image. The file is replaced
	// atomically: a crash or a failed write leaves the previous catalog, never a
	// truncated or empty one (an empty catalog file loads as "no catalog").
	db.catalogFileMu.Lock()
	defer db.catalogFileMu.Unlock()
	image := catalogToDisk(db.Catalog())
	encryptor := db.backendCatalogEncryptor()
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	bw := bufio.NewWriter(f)
	if encryptor == nil {
		err = gob.NewEncoder(bw).Encode(image)
	} else {
		var buf bytes.Buffer
		if err = gob.NewEncoder(&buf).Encode(image); err == nil {
			header := []byte(catalogCipherHeader)
			var blob []byte
			blob, err = encryptor.seal(header, buf.Bytes(), header)
			if err == nil {
				_, err = bw.Write(blob)
			}
		}
	}
	if flushErr := bw.Flush(); err == nil {
		err = flushErr
	}
	if syncErr := f.Sync(); err == nil {
		err = syncErr
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(filepath.Dir(path))
}
