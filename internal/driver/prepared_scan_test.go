package driver

import (
	"bytes"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strconv"
	"sync"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

func TestPreparedPageOwnership(t *testing.T) {
	db := openStreamingDriverDB(t, 512)
	if _, err := db.Exec("CREATE UNIQUE INDEX ids ON stream_rows(id)"); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int{4, 140} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			stmt, err := db.Prepare("SELECT id, label FROM stream_rows WHERE id BETWEEN ? AND ? ORDER BY id LIMIT " + strconv.Itoa(limit))
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			first, err := stmt.Query(300, 450)
			if err != nil {
				t.Fatal(err)
			}
			defer first.Close()
			cols, err := first.Columns()
			if err != nil {
				t.Fatal(err)
			}
			// Keep one result open while the other connection reuses its
			// prepared execution for an empty page and multiple early closes.
			for _, lo := range []int{600, 7, 200, 400} {
				var id int
				var label string
				err := stmt.QueryRow(lo, 511).Scan(&id, &label)
				if lo == 600 {
					if !errors.Is(err, sql.ErrNoRows) {
						t.Fatalf("empty page: %v", err)
					}
				} else if err != nil || id != lo {
					t.Fatalf("start %d: id=%d, err=%v", lo, id, err)
				}
			}
			count := 0
			for first.Next() {
				var id int64
				var label string
				if err := first.Scan(&id, &label); err != nil || id != int64(300+count) {
					t.Fatalf("row %d: id=%d, err=%v", count, id, err)
				}
				count++
			}
			if err := first.Err(); err != nil || count != limit {
				t.Fatalf("count=%d, err=%v", count, err)
			}
			if len(cols) != 2 || cols[0] != "id" || cols[1] != "label" {
				t.Fatalf("columns after close: %v", cols)
			}
		})
	}
}

func TestPreparedScanConversions(t *testing.T) {
	db := openStreamingDriverDB(t, 1)
	for _, q := range []string{
		"CREATE TABLE sample (id INT PRIMARY KEY, payload BLOB)",
		"CREATE INDEX sample_ids ON sample(id)",
		"INSERT INTO sample VALUES (300, X'2a'), (301, NULL)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	for _, suffix := range []string{"= ?", ">= ? ORDER BY id LIMIT 1"} {
		for _, cols := range []string{"payload", "id, payload"} {
			stmt, err := db.Prepare("SELECT " + cols + " FROM sample WHERE id " + suffix)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range []int{300, 301, 300} {
				rows, err := stmt.Query(id)
				if err != nil {
					t.Fatal(err)
				}
				if !rows.Next() {
					t.Fatalf("missing row: %v", rows.Err())
				}
				scan := func(key, blob any) error {
					if cols == "payload" {
						return rows.Scan(blob)
					}
					return rows.Scan(key, blob)
				}
				var tiny int8
				var payload []byte
				if cols != "payload" && scan(&tiny, &payload) == nil {
					t.Fatal("integer overflow accepted")
				}
				var key any
				if err := scan(&key, &payload); err != nil || cols != "payload" && key != int64(id) {
					t.Fatalf("key=%#v, err=%v", key, err)
				}
				if id == 300 {
					if !bytes.Equal(payload, []byte{42}) {
						t.Fatalf("payload %x", payload)
					}
					payload[0] = 9
				} else if payload != nil {
					t.Fatalf("NULL = %#v", payload)
				}
				var number sql.NullInt64
				var again sql.RawBytes
				if err := scan(&number, &again); err != nil || id == 300 && !bytes.Equal(again, []byte{42}) || id == 301 && again != nil {
					t.Fatalf("repeat scan: got %x, err=%v", again, err)
				}
				if cols != "payload" && (!number.Valid || number.Int64 != int64(id)) {
					t.Fatalf("scanner received %#v", number)
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
			}
			stmt.Close()
		}
	}
}

func TestPreparedPageConcurrentClose(t *testing.T) {
	for range 50 {
		p := driverPages.Get().(*engine.DriverPage)
		p.Columns.Cols = []string{"id"}
		p.Columns.Values = [][]any{{300}}
		p.Columns.RowCount = 1
		r := &pageRows{page: p, cols: p.Columns.Cols}
		if err := r.NextRow(); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Go(func() { _ = r.Close() })
		var id int
		err := r.ScanColumn(driver.ScanContext{}, 0, &id)
		if !errors.Is(err, io.EOF) && (err != nil || id != 300) {
			t.Fatalf("id=%d, err=%v", id, err)
		}
		wg.Wait()
		if err := r.NextRow(); err != io.EOF {
			t.Fatalf("next after close: %v", err)
		}
	}
}

// Exercise the bind and scan loop in isolation from database/sql's per-query
// bookkeeping. Use values outside the runtime's small integer cache.
func TestPreparedIntegerRoundTripAllocations(t *testing.T) {
	q, err := buildPreparedQuery("SELECT id FROM items WHERE id = ?")
	if err != nil || q == nil {
		t.Fatalf("prepare: %v", err)
	}
	s := &stmt{c: &conn{}, prepared: q}
	exec, err := q.acquire()
	if err != nil {
		t.Fatal(err)
	}
	defer exec.release()
	arg := driver.NamedValue{Ordinal: 1, Value: 123456}
	var id int
	allocs := testing.AllocsPerRun(100, func() {
		nv := arg
		if err := s.CheckNamedValue(&nv); err != nil {
			t.Fatal(err)
		}
		q.bindLiteral(exec.params[0], nv.Value)
		if err := scanResultValue(driver.ScanContext{}, &id, exec.params[0].Val, "id"); err != nil {
			t.Fatal(err)
		}
	})
	if id != 123456 || allocs != 0 {
		t.Fatalf("id=%d, allocations per integer=%g", id, allocs)
	}
}
