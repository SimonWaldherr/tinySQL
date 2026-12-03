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
