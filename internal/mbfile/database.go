package mbfile

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
)

// Database reads immutable UTF-8 SQLite archives. Its schema is fixed at
// open. Concurrent traversals share immutable pages and the tile plan.
type Database struct {
	f         *file
	closed    atomic.Bool
	scanPaths *sync.Pool
	planOnce  sync.Once
	tiles     *tilePlan
	planErr   error
	tables    map[string]schema
	indexes   map[string][]schema
}

type schema struct {
	name, sql string
	root      uint32
}

// Column describes a declared column. PK is its one-based ordinal in the
// primary key, or zero for a non-key column.
type Column struct {
	Name, Type string
	PK         int
}

func OpenDatabase(ctx context.Context, path string) (*Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := openFile(path)
	if err != nil {
		return nil, err
	}
	db := &Database{f: f, tables: make(map[string]schema), indexes: make(map[string][]schema)}
	// A separate pool lets the archive and shared cache be collected as
	// soon as the database is released, even if the pool still has buffers.
	db.scanPaths = &sync.Pool{New: func() any { return new([32]page) }}
	row := make(record, 5)
	budget := 8 << 20
	err = f.walk(ctx, 1, false, row, prefixFilter{}, func(_ int64, n int) error {
		if n != 5 || row[0].kind != 't' || row[1].kind != 't' || row[2].kind != 't' {
			return errCorrupt
		}
		budget -= 128 + len(row[1].b) + len(row[2].b) + len(row[4].b)
		if budget < 0 {
			return errUnsupported
		}
		kind := string(row[0].b)
		if kind != "table" && kind != "index" {
			return nil
		}
		if row[3].kind != 'i' || row[3].i < 0 || row[3].i > int64(f.pages) {
			return errCorrupt
		}
		// Virtual tables have no storage tree.
		if row[3].i == 0 {
			return nil
		}
		item := schema{name: string(row[1].b), sql: string(row[4].b), root: uint32(row[3].i)}
		name := strings.ToLower(string(row[2].b))
		if kind == "table" {
			if _, ok := db.tables[name]; ok || name != strings.ToLower(item.name) {
				return errCorrupt
			}
			db.tables[name] = item
		} else {
			db.indexes[name] = append(db.indexes[name], item)
		}
		return nil
	})
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return db, nil
}

func (db *Database) ApplicationID() int64 { return int64(db.f.applicationID) }
func (db *Database) UserVersion() int     { return int(db.f.userVersion) }

func (db *Database) Close() error {
	if db.closed.Swap(true) {
		return nil
	}
	return db.f.Close()
}

func (db *Database) HasTable(name string) bool {
	_, ok := db.tables[strings.ToLower(name)]
	return ok
}

func (db *Database) table(name string) (*table, error) {
	if db.closed.Load() {
		return nil, os.ErrClosed
	}
	entry, ok := db.tables[strings.ToLower(name)]
	if !ok {
		return nil, fmt.Errorf("sqlite: no such table %q", name)
	}
	t, err := parseTable(entry)
	if err != nil {
		return nil, fmt.Errorf("sqlite: table %q: %w", name, err)
	}
	return t, nil
}

func (db *Database) Columns(name string) ([]Column, error) {
	t, err := db.table(name)
	if err != nil {
		return nil, err
	}
	return t.cols, nil
}

func (db *Database) newCursor() *file {
	f := *db.f
	f.window = nil // Never share mutable overflow scratch between cursors.
	// Paths belong to this immutable file, so a reused path can retain its
	// last page at each depth. Each active scan owns its path exclusively.
	f.scanPath = db.scanPaths.Get().(*[32]page)
	return &f
}

func (v value) bytes() []byte {
	if v.owned {
		return v.b
	}
	return bytes.Clone(v.b)
}

func (v value) scalar() any {
	switch v.kind {
	case 'i':
		return v.i
	case 'f':
		return math.Float64frombits(uint64(v.i))
	case 'b':
		return v.bytes()
	case 't':
		return string(v.b)
	}
	return nil
}

// Scan visits rows in B-tree order, with values in declaration order. The
// callback may retain individual values, but the row slice itself is reused.
func (db *Database) Scan(ctx context.Context, name string, visit func([]any) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t, err := db.table(name)
	if err != nil {
		return err
	}
	out := make([]any, len(t.cols))
	f := db.newCursor()
	defer db.scanPaths.Put(f.scanPath)
	return t.scan(ctx, f, prefixFilter{}, func(row record) error {
		for i, v := range row {
			col := t.order[i]
			if v.kind == 'i' && t.real[col] {
				// SQLite stores integral REAL values compactly as integers.
				out[col] = float64(v.i)
			} else {
				out[col] = v.scalar()
			}
		}
		return visit(out)
	})
}

func (t *table) scan(ctx context.Context, f *file, filter prefixFilter, visit func(record) error) error {
	row := make(record, len(t.cols))
	return f.walk(ctx, t.root, t.withoutRowID, row, filter, func(id int64, n int) error {
		if err := t.finish(row, id, n); err != nil {
			return err
		}
		return visit(row)
	})
}

// ALTER TABLE ADD COLUMN can leave older records physically shorter.
func (t *table) finish(row record, id int64, n int) error {
	if n == 0 {
		return errCorrupt
	}
	for i := n; i < len(row); i++ {
		col := t.order[i]
		if t.cols[col].PK != 0 {
			return errCorrupt
		}
		row[i] = t.defaults[col]
		if row[i].kind == '?' {
			return errUnsupported
		}
	}
	if t.alias >= 0 {
		if row[t.alias].kind != 0 {
			return errCorrupt
		}
		row[t.alias] = integer(id)
	}
	return nil
}
