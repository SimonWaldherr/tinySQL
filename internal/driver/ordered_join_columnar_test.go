package driver

import (
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"testing"
)

func TestOrderedJoinPageColumnarDriver(t *testing.T) {
	db := openStreamingDriverDB(t, 520)
	if _, err := db.Exec(`CREATE TABLE details (id INT, payload BLOB)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO details VALUES (518, ?), (519, NULL)`, []byte{0xab, 0xff}); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	connection, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()

	const projection = `SELECT s.id AS "Event ID", d.payload AS Payload
		FROM stream_rows AS s JOIN details AS d ON s.id = d.id `
	const order = `ORDER BY "Event ID" DESC LIMIT 2`
	if err := connection.Raw(func(raw any) error {
		c := raw.(*conn)
		inspect := func(result driver.Rows, columnar bool, payload []byte) {
			t.Helper()
			defer result.Close()
			if got := result.(*rows).columnar.Load() != nil; got != columnar {
				t.Fatalf("columnar result = %t, want %t", got, columnar)
			}
			if got := result.Columns(); !reflect.DeepEqual(got, []string{"Event ID", "Payload"}) {
				t.Fatalf("columns = %v", got)
			}
			var values [2]driver.Value
			for _, want := range [][2]driver.Value{{int64(519), nil}, {int64(518), payload}} {
				if err := result.Next(values[:]); err != nil || !reflect.DeepEqual(values, want) {
					t.Fatalf("values = %v, want %v, err = %v", values, want, err)
				}
			}
			if err := result.Next(values[:]); !errors.Is(err, io.EOF) {
				t.Fatalf("end of result = %v, want EOF", err)
			}
		}
		prepared, err := c.PrepareContext(ctx, projection+order)
		if err != nil {
			return err
		}
		defer prepared.Close()
		execution := prepared.(driver.StmtQueryContext)
		before, err := execution.QueryContext(ctx, nil)
		if err != nil {
			return err
		}
		defer before.Close()
		if _, err := c.ExecContext(ctx, `UPDATE details SET payload = ? WHERE id = 518`, []driver.NamedValue{{Ordinal: 1, Value: []byte{0x7f}}}); err != nil {
			return err
		}
		after, err := execution.QueryContext(ctx, nil)
		if err != nil {
			return err
		}
		inspect(before, true, []byte{0xab, 0xff})
		inspect(after, true, []byte{0x7f})
		fallback, err := c.QueryContext(ctx, projection+`ORDER BY s.id DESC LIMIT 2`, nil)
		if err != nil {
			return err
		}
		inspect(fallback, false, []byte{0x7f})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestUnpagedJoinColumnarDriver(t *testing.T) {
	db := openStreamingDriverDB(t, 520)
	if _, err := db.Exec(`CREATE TABLE details (id INT, payload BLOB)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO details VALUES (518, ?), (518, NULL), (519, ?), (NULL, NULL)`, []byte{0xab}, []byte{0xcd}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO stream_rows VALUES (NULL, 'missing join key')`); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	connection, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	const from = ` FROM stream_rows AS s JOIN details AS d ON s.id = d.id`
	const projection = `SELECT s.id AS "Event ID", d.payload AS Payload`
	wantRows := [][]driver.Value{{int64(518), []byte{0xab}}, {int64(518), nil}, {int64(519), []byte{0xcd}}}
	for _, tc := range []struct {
		name, query string
		columnar    bool
		cols        []string
		rows        [][]driver.Value
	}{
		{"all", projection + from, true, []string{"Event ID", "Payload"}, wantRows},
		{"filter", projection + from + ` WHERE s.id = 518 AND d.payload IS NOT NULL`, true, []string{"Event ID", "Payload"}, wantRows[:1]},
		{"empty", projection + from + ` WHERE s.id = 1`, true, []string{"Event ID", "Payload"}, nil},
		{"colliding aliases", `SELECT s.id AS item, d.payload AS ITEM` + from, false, []string{"item", "ITEM"},
			[][]driver.Value{{[]byte{0xab}, []byte{0xab}}, {nil, nil}, {[]byte{0xcd}, []byte{0xcd}}}},
		{"expression", `SELECT s.id + 1 AS item` + from, false, []string{"item"},
			[][]driver.Value{{int64(519)}, {int64(519)}, {int64(520)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := connection.Raw(func(raw any) error {
				stmt, err := raw.(*conn).PrepareContext(ctx, tc.query)
				if err != nil {
					return err
				}
				defer stmt.Close()
				result, err := stmt.(driver.StmtQueryContext).QueryContext(ctx, nil)
				if err != nil {
					return err
				}
				defer result.Close()
				if got := result.(*rows).columnar.Load() != nil; got != tc.columnar {
					t.Fatalf("columnar result = %t, want %t", got, tc.columnar)
				}
				if got := result.Columns(); !reflect.DeepEqual(got, tc.cols) {
					t.Fatalf("columns = %v, want %v", got, tc.cols)
				}
				values := make([]driver.Value, len(tc.cols))
				for _, want := range tc.rows {
					if err := result.Next(values); err != nil || !reflect.DeepEqual(values, want) {
						t.Fatalf("values = %v, want %v, err = %v", values, want, err)
					}
				}
				if err := result.Next(values); !errors.Is(err, io.EOF) {
					t.Fatalf("end of result = %v, want EOF", err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRankedJoinAggregateColumnarDriver(t *testing.T) {
	db := openStreamingDriverDB(t, 520)
	if _, err := db.Exec(`CREATE TABLE details (id INT, kind TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO details VALUES (514,'a'), (515,'b'), (516,'c'), (517,'d'), (518,'e'), (519,'f')`); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	connection, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()

	const query = `SELECT d.kind AS "Label", COUNT(*) AS n, SUM(s.id) AS total
		FROM stream_rows AS s JOIN details AS d ON s.id = d.id
		GROUP BY d.kind ORDER BY total DESC, "Label" `
	for _, tt := range []struct {
		name     string
		page     string
		labels   string
		columnar bool
	}{
		{"prefix", "LIMIT 2 OFFSET 1", "ed", true},
		{"suffix", "LIMIT 2 OFFSET 4", "ba", true},
		{"empty", "LIMIT 2 OFFSET 8", "", true},
		{"full sorter", "LIMIT 6", "fedcba", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := connection.Raw(func(raw any) error {
				prepared, err := raw.(*conn).PrepareContext(ctx, query+tt.page)
				if err != nil {
					return err
				}
				defer prepared.Close()
				result, err := prepared.(driver.StmtQueryContext).QueryContext(ctx, nil)
				if err != nil {
					return err
				}
				defer result.Close()
				if got := result.(*rows).columnar.Load() != nil; got != tt.columnar {
					t.Fatalf("columnar result = %t, want %t", got, tt.columnar)
				}
				if got := result.Columns(); !reflect.DeepEqual(got, []string{"Label", "n", "total"}) {
					t.Fatalf("columns = %v", got)
				}
				var values [3]driver.Value
				for _, label := range tt.labels {
					want := [3]driver.Value{string(label), int64(1), int64(label-'a') + 514}
					if err := result.Next(values[:]); err != nil || !reflect.DeepEqual(values, want) {
						t.Fatalf("values = %v, want %v, err = %v", values, want, err)
					}
				}
				if err := result.Next(values[:]); !errors.Is(err, io.EOF) {
					t.Fatalf("end of result = %v, want EOF", err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
