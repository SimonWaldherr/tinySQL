package mbfile

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
)

var errUnsupported = errors.New("mbtiles: unsupported layout, use sqliteimport for other schemas")

type Reader struct {
	mu                        sync.Mutex
	f                         *file
	coords, rows, images, ids uint32
	flat                      bool
	metadata                  map[string]string
}

// Open accepts only known physical column orders and binary ascending keys.
// SQL text is matched against a whitelist, never executed.
func Open(ctx context.Context, path string) (*Reader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := openFile(path)
	if err != nil {
		return nil, err
	}
	r := &Reader{f: f, metadata: make(map[string]string)}
	if err = r.schema(ctx); err != nil {
		_ = f.Close()
		return nil, err
	}
	return r, nil
}

func (r *Reader) schema(ctx context.Context) error {
	var meta uint32
	var direct, ipk bool
	const xyz = "zoom_level integer,tile_column integer,tile_row integer,"
	const keys = "(zoom_level,tile_column,tile_row)"
	err := r.f.scan(ctx, 1, func(row record) error {
		kind, name, table := string(row[0].b), strings.ToLower(string(row[1].b)), strings.ToLower(string(row[2].b))
		if kind != "table" && kind != "index" {
			return nil
		}
		if row[3].kind != 'i' || row[3].i < 0 || row[3].i > int64(r.f.pages) {
			return errCorrupt
		}
		root := uint32(row[3].i)
		sql := strings.Join(strings.Fields(strings.ToLower(string(row[4].b))), " ")
		sql = strings.NewReplacer(" (", "(", ", ", ",", " )", ")", " not null", "").Replace(sql)
		sql = strings.ReplaceAll(sql, "( ", "(")
		if kind == "index" {
			prefix := "create unique index " + name + " on " + table
			if sql == prefix+keys && (table == "map" || table == "tiles") {
				r.coords = root
			}
			if sql == prefix+"(tile_id)" && table == "images" {
				r.ids = root
			}
			return nil
		}
		switch name {
		case "metadata":
			if sql != "create table metadata(name text,value text)" && sql != "create table metadata(name text primary key,value text)" {
				return errUnsupported
			}
			meta = root
		case "map", "tiles":
			if r.rows != 0 || direct {
				return errUnsupported
			}
			switch sql {
			case "create table map(" + xyz + "tile_id integer,primary key" + keys + ") without rowid":
				direct = true
				r.coords = root
			case "create table map(" + xyz + "tile_id text)":
				r.rows = root
			case "create table tiles(" + xyz + "tile_data blob)":
				r.flat = true
				r.rows = root
			default:
				return errUnsupported
			}
		case "images":
			switch sql {
			case "create table images(tile_data blob,tile_id integer primary key)":
				ipk = true
			case "create table images(tile_data blob,tile_id text)":
			default:
				return errUnsupported
			}
			r.images = root
		}
		return nil
	})
	if err != nil {
		return err
	}
	if r.coords == 0 || (!direct && r.rows == 0) || (!r.flat && (r.images == 0 || ipk != direct || (!ipk && r.ids == 0))) {
		return errUnsupported
	}
	if meta == 0 {
		return nil
	}
	budget := 4 << 20
	return r.f.scan(ctx, meta, func(row record) error {
		budget -= len(row[0].b) + len(row[1].b) + 64
		if budget < 0 || row[0].kind != 't' || row[1].kind != 't' {
			return errCorrupt
		}
		k := string(row[0].b)
		if _, ok := r.metadata[k]; ok {
			return errCorrupt
		}
		r.metadata[k] = string(row[1].b)
		return nil
	})
}

func (r *Reader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.f == nil {
		return nil
	}
	err := r.f.Close()
	r.f = nil
	return err
}

func (r *Reader) Metadata(ctx context.Context, key string) (string, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.f == nil {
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
	if r.f == nil {
		return nil, false, os.ErrClosed
	}
	a, b, c := integer(int64(z)), integer(int64(x)), integer(int64(y))
	row, ok, err := r.f.find(ctx, r.coords, true, 4, a, b, c)
	if err != nil || !ok {
		return nil, false, err
	}
	if r.rows != 0 {
		if row[3].kind != 'i' {
			return nil, false, errCorrupt
		}
		row, ok, err = r.f.find(ctx, r.rows, false, 4, row[3])
		if err != nil {
			return nil, false, err
		}
		if !ok || row[0].kind != 'i' || row[1].kind != 'i' || row[2].kind != 'i' || row[0].i != a.i || row[1].i != b.i || row[2].i != c.i {
			return nil, false, errCorrupt
		}
	}
	data := row[3]
	if !r.flat {
		id := row[3]
		if r.rows != 0 {
			if id.kind != 't' {
				return nil, false, errCorrupt
			}
			idx, found, e := r.f.find(ctx, r.ids, true, 2, id)
			if e != nil {
				return nil, false, e
			}
			if !found {
				return nil, false, errCorrupt
			}
			id = idx[1]
		}
		if id.kind != 'i' {
			return nil, false, errCorrupt
		}
		image, found, e := r.f.find(ctx, r.images, false, 2, id)
		if e != nil {
			return nil, false, e
		}
		if !found || r.rows != 0 && (image[1].kind != 't' || string(image[1].b) != string(row[3].b)) {
			return nil, false, errCorrupt
		}
		data = image[0]
	}
	if data.kind != 'b' || len(data.b) == 0 {
		return nil, false, errCorrupt
	}
	if data.owned {
		return data.b[:len(data.b):len(data.b)], true, nil
	}
	return append([]byte(nil), data.b...), true, nil
}
