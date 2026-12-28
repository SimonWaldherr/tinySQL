package driver

import (
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"testing"
)

func TestOrderedViewportColumns(t *testing.T) {
	db := openStreamingDriverDB(t, 1)
	for _, sql := range []string{
		"CREATE TABLE points (id INT, lat REAL, lon REAL, shape BLOB)",
		"INSERT INTO points VALUES (3, 48, 12, NULL), (2, 48, 11, NULL), (1, 49, 12, NULL), (4, 48, 15, NULL)",
		"CREATE INDEX coords ON points(lat, lon)",
	} {
		if _, err := db.Exec(sql); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec("UPDATE points SET shape = ? WHERE id = 1", []byte{1, 2}); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	connection, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if err := connection.Raw(func(raw any) error {
		c := raw.(*conn)
		stmt, err := c.PrepareContext(ctx, `SELECT id AS "Point ID", shape FROM points
			WHERE lat BETWEEN 48 AND 49 AND lon BETWEEN ? AND 12 ORDER BY id DESC`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, west := range []float64{12, 11, 13} {
			r, err := stmt.(driver.StmtQueryContext).QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: west}})
			if err != nil {
				return err
			}
			defer r.Close()
			if !reflect.DeepEqual(r.Columns(), []string{"Point ID", "shape"}) {
				t.Fatalf("columns %v", r.Columns())
			}
			if west <= 12 && r.(*rows).columnar.Load() == nil {
				t.Fatal("materialized row maps for a direct projection")
			}
			var dest [2]driver.Value
			for _, id := range []int64{3, 2, 1} {
				if west > 12 || id == 2 && west > 11 {
					continue
				}
				var shape driver.Value
				if id == 1 {
					shape = []byte{1, 2}
				}
				if err := r.Next(dest[:]); err != nil || !reflect.DeepEqual(dest, [2]driver.Value{id, shape}) {
					t.Fatalf("west %g, id %d: got %v, err %v", west, id, dest, err)
				}
				if id == 1 {
					dest[1].([]byte)[0] = 9
				}
			}
			if err := r.Next(dest[:]); !errors.Is(err, io.EOF) {
				t.Fatalf("expected EOF, got %v", err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
