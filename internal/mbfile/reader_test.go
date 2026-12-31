package mbfile

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
)

func TestTableScan(t *testing.T) {
	ctx := t.Context()
	db, err := OpenDatabase(ctx, "testdata/flat.mbtiles")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const name = `places, "old"`
	if db.ApplicationID() != 1234 || db.UserVersion() != 9 || !db.HasTable(name) {
		t.Fatal("missing header or table")
	}
	cols, err := db.Columns(name)
	if err != nil {
		t.Fatal(err)
	}
	if len(cols) != 9 || cols[1].PK != 1 || cols[3].Type != "DOUBLE PRECISION" || cols[0].Type != "VARCHAR(25)" {
		t.Fatal(cols)
	}
	want := []any{"Wien", int64(-19), float64(4), 0.5, int64(-4611686018427387907), []byte{}, "O'Hare", int64(-1), nil}
	n := 0
	err = db.Scan(ctx, name, func(v []any) error {
		if !reflect.DeepEqual(v, want) {
			t.Fatalf("row %#v, want %#v", v, want)
		}
		n++
		return nil
	})
	if err != nil || n != 1 {
		t.Fatalf("scan rows=%d err=%v", n, err)
	}
	stop := errors.New("stop scan")
	if err := db.Scan(ctx, name, func([]any) error { return stop }); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	defer cancel()
	n = 0
	err = db.Scan(cancelled, "tiles", func([]any) error { n++; cancel(); return nil })
	if !errors.Is(err, context.Canceled) || n != 1 {
		t.Fatalf("cancel rows=%d err=%v", n, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Columns(name); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
}

func TestTileLayouts(t *testing.T) {
	for _, name := range []string{"flat", "normalized"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			r, err := Open(ctx, "testdata/"+name+".mbtiles")
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			p := r.tiles
			if p.coords.root == 0 || p.images != nil && p.images.root == 0 {
				t.Fatal("index not selected")
			}
			size := 10
			if name == "normalized" {
				size = 16
			} else if v, ok, err := r.Metadata(ctx, "format"); err != nil || !ok || v != "png" {
				t.Fatalf("metadata %s %v %v", v, ok, err)
			}
			count := 0
			err = ScanTiles(ctx, r.db, []int{4}, func(z, x, y int, data []byte) error {
				count++
				if z != 4 || x < 0 || y < 0 || x >= size || y >= size {
					t.Fatalf("unexpected coordinates: %d/%d/%d", z, x, y)
				}
				want := []byte(fmt.Sprintf("%04d", x*size+y))
				if name == "normalized" {
					want = []byte{0, 255}
				}
				if x == size-1 && y == size-1 {
					if name == "normalized" {
						want = make([]byte, 1025)
					} else {
						want = make([]byte, 4609)
					}
				}
				if !bytes.Equal(data, want) {
					t.Fatalf("scan mismatch at %d/%d", x, y)
				}
				data[0]++
				got, ok, err := r.LookupTile(ctx, z, x, y)
				if err != nil || !ok || !bytes.Equal(got, want) {
					t.Fatalf("lookup mismatch at %d/%d: %v", x, y, err)
				}
				got[0]++
				return nil
			})
			if err != nil || count != size*size {
				t.Fatalf("scan count=%d err=%v", count, err)
			}
			if _, ok, err := r.LookupTile(ctx, 5, 0, 0); ok || err != nil {
				t.Fatalf("miss: %v %v", ok, err)
			}
		})
	}
}

func TestUnindexedAndPartial(t *testing.T) {
	r, err := Open(t.Context(), "testdata/plain.mbtiles")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	got, ok, err := r.LookupTile(t.Context(), 2, 1, 1)
	if err != nil || !ok || !bytes.Equal(got, []byte{255}) {
		t.Fatalf("got %x %v %v", got, ok, err)
	}
	if _, ok, err := r.LookupTile(t.Context(), 1, 0, 0); ok || err == nil {
		t.Fatal("ambiguous coordinate accepted")
	}
}

func TestZoomSkipsOverflow(t *testing.T) {
	raw, err := os.ReadFile("testdata/flat.mbtiles")
	if err != nil {
		t.Fatal(err)
	}
	// The last overflow page of tile 4/9/9 ends in its note. Give this
	// page an invalid next pointer so that reading the chain would fail.
	end := bytes.Index(raw, []byte("overflow"))
	pageSize := int(be.Uint16(raw[16:]))
	if end < pageSize || (end+len("overflow"))%pageSize != 0 {
		t.Fatal("expected an overflow page ending in the tile note")
	}
	be.PutUint32(raw[end-end%pageSize:], 1)
	path := t.TempDir() + "/bad.mbtiles"
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	db, err := OpenDatabase(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	count := 0
	visit := func(z, x, y int, data []byte) error {
		count++
		return nil
	}
	if err := ScanTiles(ctx, db, []int{0}, visit); err != nil || count != 1 {
		t.Fatalf("zoom 0: count=%d err=%v", count, err)
	}
	if err := ScanTiles(ctx, db, []int{4}, visit); !errors.Is(err, errCorrupt) {
		t.Fatalf("zoom 4: %v", err)
	}
}

func FuzzSchema(f *testing.F) {
	f.Add(`CREATE TABLE "tiles" (x INTEGER PRIMARY KEY, label text default 'O''Case', y BLOB)`)
	f.Add("CREATE TABLE t(a TEXT, b INT, PRIMARY KEY (a,b DESC)) WITHOUT ROWID")
	f.Fuzz(func(t *testing.T, sql string) {
		if len(sql) > 65536 {
			return
		}
		_, _ = parseTable(schema{sql: sql})
	})
}

// A zoom-0 query must stay on the leftmost path. The rightmost child
// contains only zoom-4 tiles, including ordinary cells without overflow.
func TestZoomSkipsUnselectedSubtree(t *testing.T) {
	ctx := t.Context()
	const fixture = "testdata/flat.mbtiles"
	db, err := OpenDatabase(ctx, fixture)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if len(db.f.cache) > int(db.f.pages) {
		t.Fatal("cache allocated for more pages than the file contains")
	}
	plan, err := db.plan()
	if err != nil {
		t.Fatal(err)
	}
	root, err := db.f.node(ctx, plan.coords.root, true, nil)
	if err != nil || !root.interior {
		t.Fatalf("want an interior page: %v", err)
	}
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	raw[int(root.right-1)*db.f.size] = 0
	path := t.TempDir() + "/missing-page.mbtiles"
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	broken, err := OpenDatabase(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer broken.Close()
	n := 0
	visit := func(_, _, _ int, _ []byte) error {
		n++
		return nil
	}
	if err := ScanTiles(ctx, broken, []int{0}, visit); err != nil || n != 1 {
		t.Fatalf("zoom 0 returned %d rows: %v", n, err)
	}
	if err := ScanTiles(ctx, broken, []int{4}, visit); !errors.Is(err, errCorrupt) {
		t.Fatalf("zoom 4 failed to report the broken page: %v", err)
	}
}

func TestScanRetainsPageBackedValues(t *testing.T) {
	db, err := OpenDatabase(t.Context(), "testdata/flat.mbtiles")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var tiles [99][]byte
	err = db.Scan(t.Context(), "tiles", func(row []any) error {
		if row[3] == int64(4) && row[4] == "x,y" {
			idx := row[2].(int64)*10 + row[1].(int64)
			tiles[idx] = row[0].([]byte)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, data := range tiles {
		if string(data) != fmt.Sprintf("%04d", i) {
			t.Fatalf("tile %d changed after scanning later pages: %x", i, data)
		}
	}
}
