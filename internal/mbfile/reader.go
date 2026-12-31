package mbfile

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
)

type Reader struct {
	mu       sync.Mutex
	db       *Database
	tiles    *tilePlan
	metadata map[string]string
}

// Open plans exact TMS lookups over a flat or normalized MBTiles archive.
func Open(ctx context.Context, path string) (*Reader, error) {
	db, err := OpenDatabase(ctx, path)
	if err != nil {
		return nil, err
	}
	tiles, err := db.plan()
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	r := &Reader{db: db, tiles: tiles, metadata: map[string]string{}}
	if db.HasTable("metadata") {
		err = r.loadMetadata(ctx)
		if err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return r, nil
}

func (r *Reader) loadMetadata(ctx context.Context) error {
	t, err := r.db.table("metadata")
	if err != nil {
		return err
	}
	name, val := t.field("name"), t.field("value")
	if name < 0 || val < 0 {
		return errUnsupported
	}
	budget := 4 << 20
	return t.scan(ctx, r.db.f, prefixFilter{}, func(row record) error {
		k, v := row[name], row[val]
		budget -= len(k.b) + len(v.b) + 64
		if budget < 0 || k.kind != 't' || v.kind != 't' {
			return errCorrupt
		}
		if _, ok := r.metadata[string(k.b)]; ok {
			return errCorrupt
		}
		r.metadata[string(k.b)] = string(v.b)
		return nil
	})
}

func (r *Reader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return nil
	}
	err := r.db.Close()
	r.db = nil
	return err
}

func (r *Reader) Metadata(ctx context.Context, key string) (string, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return "", false, os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	v, ok := r.metadata[key]
	return v, ok, nil
}

func (r *Reader) LookupTile(ctx context.Context, z, x, y int) ([]byte, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return nil, false, os.ErrClosed
	}
	p := r.tiles
	defer clear(p.coords.row)
	if p.images != nil {
		defer clear(p.images.row)
	}
	row, ok, err := p.coords.lookup(ctx, r.db.f, integer(int64(z)), integer(int64(x)), integer(int64(y)))
	if err != nil || !ok {
		return nil, false, err
	}
	data, err := p.tile(ctx, r.db.f, row)
	return data.bytes(), err == nil, err
}

type tilePlan struct {
	coords, images *access
	field, data    int
}

func (db *Database) plan() (*tilePlan, error) {
	name, payload := "tiles", "tile_data"
	if !db.HasTable(name) {
		if db.HasTable("tiles_with_hash") {
			name = "tiles_with_hash"
		} else if db.HasTable("map") && db.HasTable("images") {
			name, payload = "map", "tile_id"
		} else {
			return nil, errUnsupported
		}
	}
	coords, err := db.access(name, "zoom_level", "tile_column", "tile_row")
	if err != nil {
		return nil, err
	}
	p := &tilePlan{coords: coords, field: coords.table.field(payload)}
	if p.field < 0 {
		return nil, errUnsupported
	}
	if payload == "tile_id" {
		p.images, err = db.access("images", "tile_id")
		if err != nil {
			return nil, err
		}
		p.data = p.images.table.field("tile_data")
		if p.data < 0 {
			return nil, errUnsupported
		}
	}
	return p, nil
}

func (p *tilePlan) tile(ctx context.Context, f *file, row record) (value, error) {
	data := row[p.field]
	if p.images != nil {
		image, ok, err := p.images.lookup(ctx, f, data)
		if err != nil {
			return value{}, err
		}
		if !ok {
			return value{}, errCorrupt
		}
		data = image[p.data]
	}
	if data.kind != 'b' || len(data.b) == 0 {
		return value{}, errCorrupt
	}
	return data, nil
}

// ScanTiles visits TMS tiles in storage order, filtering optional zooms
// before resolving image IDs. Returned payloads belong to the caller.
func ScanTiles(ctx context.Context, db *Database, zooms []int, visit func(z, x, y int, data []byte) error) error {
	return scanTiles(ctx, db, zooms, false, visit)
}

// ScanTilesBorrowed lends each payload until visit returns. The callback
// must neither modify the bytes nor retain them after it returns.
func ScanTilesBorrowed(ctx context.Context, db *Database, zooms []int, visit func(z, x, y int, data []byte) error) error {
	return scanTiles(ctx, db, zooms, true, visit)
}

func scanTiles(ctx context.Context, db *Database, zooms []int, borrow bool, visit func(z, x, y int, data []byte) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p, err := db.plan()
	if err != nil {
		return err
	}
	if p.images != nil && p.images.root == 0 {
		return fmt.Errorf("%w: scanning normalized MBTiles requires an image ID key", errUnsupported)
	}
	f := db.newCursor(p.images != nil)
	lookup := f
	if borrow {
		f.recordBuf = []byte{}
		if p.images != nil {
			// The map key may point into an overflow record. Share cached
			// pages but give the nested image lookup its own record buffer.
			images := *f
			lookup = &images
		}
	}
	var filter prefixFilter
	if len(zooms) > 0 {
		z := p.coords.fields[0]
		filter = prefixFilter{length: z + 1, skip: func(row record) bool {
			return row[z].kind == 'i' && !slices.Contains(zooms, int(row[z].i))
		}}
	}
	return p.coords.scanZooms(ctx, f, zooms, filter, func(row record) error {
		var xyz [3]int
		for i, idx := range p.coords.fields {
			v := row[idx]
			if v.kind != 'i' || int64(int(v.i)) != v.i {
				return errCorrupt
			}
			xyz[i] = int(v.i)
		}
		if len(zooms) > 0 && !slices.Contains(zooms, xyz[0]) {
			return nil
		}
		data, err := p.tile(ctx, lookup, row)
		if err != nil {
			return err
		}
		if borrow {
			return visit(xyz[0], xyz[1], xyz[2], data.b)
		}
		return visit(xyz[0], xyz[1], xyz[2], data.bytes())
	})
}

// access resolves a unique key through the primary B-tree, a secondary
// index with a rowid suffix, or a duplicate-checking linear scan.
type access struct {
	table  *table
	fields []int
	root   uint32
	order  [3]int
	desc   uint8
	row    record
}

func (db *Database) access(name string, keys ...string) (*access, error) {
	t, err := db.table(name)
	if err != nil {
		return nil, err
	}
	a := &access{table: t, row: make(record, len(t.cols))}
	for _, k := range keys {
		i := t.field(k)
		if i < 0 {
			return nil, errUnsupported
		}
		a.fields = append(a.fields, i)
	}
	if len(keys) == 1 && t.alias == a.fields[0] {
		a.root = t.root
		return a, nil
	}
	use := func(key constraint, root uint32) bool {
		if len(keys) != len(key.names) || key.nonBinary {
			return false
		}
		for i, k := range key.names {
			pos := t.column(k)
			if pos < 0 || t.nonBinary[pos] {
				return false
			}
			j := slices.Index(a.fields, t.field(k))
			if j < 0 || slices.Contains(a.order[:i], j) {
				return false
			}
			a.order[i] = j
		}
		a.root, a.desc = root, key.desc
		return true
	}
	indexes := db.indexes[name]
	ordinal := 0
	for _, key := range t.constraints {
		if key.primary && t.alias >= 0 {
			continue
		}
		if t.withoutRowID {
			if key.primary && use(key, t.root) {
				return a, nil
			}
			continue
		}
		ordinal++
		expected := fmt.Sprintf("sqlite_autoindex_%s_%d", t.name, ordinal)
		for _, idx := range indexes {
			if idx.sql == "" && strings.EqualFold(expected, idx.name) && use(key, idx.root) {
				return a, nil
			}
		}
	}
	if !t.withoutRowID {
		for _, idx := range indexes {
			if idx.sql == "" {
				continue
			}
			q, err := tokens(idx.sql)
			if err != nil || len(q) < 7 || !strings.EqualFold(q[1], "unique") || !strings.EqualFold(q[2], "index") {
				continue
			}
			parts, tail, err := terms(q[6:])
			// A partial index cannot answer a general point lookup.
			if err != nil || len(tail) != 0 {
				continue
			}
			key, err := keyColumns(parts)
			if err == nil && use(key, idx.root) {
				return a, nil
			}
		}
	}
	return a, nil
}

func (a *access) matches(row record, keys []value) (bool, error) {
	for i, v := range keys {
		n, err := compare(row[a.fields[i]], v)
		if err != nil || n != 0 {
			return false, err
		}
	}
	return true, nil
}

func (a *access) lookup(ctx context.Context, f *file, keys ...value) (record, bool, error) {
	t := a.table
	if a.root == 0 {
		found := false
		filter := prefixFilter{length: slices.Max(a.fields) + 1, skip: func(row record) bool {
			match, err := a.matches(row, keys)
			return err == nil && !match
		}}
		err := t.scan(ctx, f, filter, func(row record) error {
			match, err := a.matches(row, keys)
			if err != nil || !match {
				return err
			}
			if found {
				return errCorrupt
			}
			copy(a.row, row)
			found = true
			return nil
		})
		return a.row, found, err
	}

	var ordered [3]value
	for i := range keys {
		ordered[i] = keys[a.order[i]]
	}
	search := ordered[:len(keys)]
	if a.root != t.root {
		var idx [4]value
		n, ok, err := f.find(ctx, a.root, true, idx[:], a.desc, search...)
		if err != nil || !ok {
			return nil, false, err
		}
		if n != len(keys)+1 || idx[n-1].kind != 'i' {
			return nil, false, errCorrupt
		}
		search = idx[n-1 : n]
	}
	if !t.withoutRowID && search[0].kind != 'i' {
		return nil, false, errCorrupt
	}
	n, ok, err := f.find(ctx, t.root, t.withoutRowID, a.row, a.desc, search...)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		if a.root != t.root {
			return nil, false, errCorrupt
		}
		return nil, false, nil
	}
	if err = t.finish(a.row, search[0].i, n); err != nil {
		return nil, false, err
	}
	if match, err := a.matches(a.row, keys); err != nil || !match {
		return nil, false, errCorrupt
	}
	return a.row, true, nil
}
