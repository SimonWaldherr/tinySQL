package driver

import (
	"bytes"
	"context"
	"database/sql/driver"
	"io"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestCompletedStreamReleasesResourcesBeforeConsumption(t *testing.T) {
	for _, rowCount := range []int{0, 1, 64} {
		t.Run(strconv.Itoa(rowCount), func(t *testing.T) {
			db := storage.NewDB()
			t.Cleanup(func() { _ = db.Close() })
			srv := newServer(db, cfg{tenant: "default", maxReaders: 1})
			c := &conn{srv: srv, tenant: "default"}
			if _, err := c.execSQL(context.Background(), `CREATE TABLE completed_rows (id INT, payload BLOB)`); err != nil {
				t.Fatal(err)
			}
			table, err := db.Get("default", "completed_rows")
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < rowCount; i++ {
				table.Rows = append(table.Rows, []any{i, []byte{byte(i), 255}})
			}
			table.Version++
			prepared, err := buildPreparedQuery(`SELECT id, ? AS bound_payload, payload FROM completed_rows`)
			if err != nil || prepared == nil {
				t.Fatalf("prepare: %v", err)
			}
			exec, err := prepared.acquire()
			if err != nil {
				t.Fatal(err)
			}
			payload := []byte{1, 2, 255}
			prepared.bind(exec, []driver.NamedValue{{Ordinal: 1, Value: payload}})
			rawRows, err := c.queryStatementWithExecution(context.Background(), exec.statement, exec)
			if err != nil {
				t.Fatal(err)
			}
			defer rawRows.Close()
			if got := exec.params[0].Val; got != nil {
				t.Fatalf("AST was still bound after query returned: %v", got)
			}
			if got := len(srv.readerPool); got != 0 {
				t.Fatalf("reserved readers = %d, want 0", got)
			}
			// Rebind the released AST before reading its buffered output. Those
			// rows must retain the original values independently of the AST.
			reused, err := prepared.acquire()
			if err != nil {
				t.Fatal(err)
			}
			defer reused.release()
			rebound := []byte{9}
			prepared.bind(reused, []driver.NamedValue{{Ordinal: 1, Value: rebound}})
			dest := make([]driver.Value, 3)
			for i := 0; i < rowCount; i++ {
				if err := rawRows.Next(dest); err != nil {
					t.Fatal(err)
				}
				if dest[0] != int64(i) || !bytes.Equal(dest[1].([]byte), payload) || !bytes.Equal(dest[2].([]byte), []byte{byte(i), 255}) {
					t.Fatalf("row %d changed after releasing its AST: %v", i, dest)
				}
			}
			if err := rawRows.Next(dest); err != io.EOF {
				t.Fatalf("terminal Next = %v, want EOF", err)
			}
			if err := rawRows.Close(); err != nil {
				t.Fatal(err)
			}
			if got, ok := reused.params[0].Val.([]byte); !ok || !bytes.Equal(got, rebound) {
				t.Fatalf("closing completed rows reset the borrowed AST: %v", reused.params[0].Val)
			}
		})
	}
}

func TestCompletedRowsPreservesTerminalError(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("completed_error", []storage.Column{{Name: "payload", Type: storage.BlobType}}, false)
	payload := []byte{42}
	table.Rows = [][]any{{payload}, {}} // The second row fails projection.
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	c := &conn{srv: newServer(db, cfg{tenant: "default"}), tenant: "default"}
	stmt, err := engine.NewParser(`SELECT payload AS "Payload" FROM completed_error`).ParseStatement()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := c.queryStatement(context.Background(), stmt)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	r, ok := raw.(*completedRows)
	if !ok {
		t.Fatalf("result type = %T, want completedRows", raw)
	}
	if cols := r.Columns(); len(cols) != 1 || cols[0] != "Payload" {
		t.Fatalf("columns = %v", cols)
	}
	dest := make([]driver.Value, 1)
	if err := r.Next(dest); err != nil {
		t.Fatal(err)
	}
	if got, ok := dest[0].([]byte); !ok || !bytes.Equal(got, payload) {
		t.Fatalf("first row = %v", dest)
	} else {
		got[0] = 9
	}
	if payload[0] != 42 {
		t.Fatal("result exposed the source BLOB")
	}
	if err := r.Next(dest); err == nil || err == io.EOF {
		t.Fatalf("next after first row = %v, want projection error", err)
	} else if closeErr := r.Close(); closeErr != err {
		t.Fatalf("Close = %v, want %v", closeErr, err)
	}
}

func TestCompletedScalarRowsKeepBlobOwnershipAndNull(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	c := &conn{srv: newServer(db, cfg{tenant: "default"}), tenant: "default"}
	ctx := t.Context()
	for _, query := range []string{
		`CREATE TABLE scalar_result (id INT PRIMARY KEY, payload BLOB)`,
		`INSERT INTO scalar_result VALUES (1, X'2a'), (2, NULL)`,
	} {
		if _, err := c.execSQL(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []int{1, 2, 3, 1} {
		stmt, err := engine.NewParser(`SELECT payload AS "Payload" FROM scalar_result WHERE id = ` + strconv.Itoa(id)).ParseStatement()
		if err != nil {
			t.Fatal(err)
		}
		raw, err := c.queryStatement(ctx, stmt)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := raw.(*completedScalarRows); !ok {
			t.Fatalf("result type = %T, want completedScalarRows", raw)
		}
		if cols := raw.Columns(); len(cols) != 1 || cols[0] != "Payload" {
			t.Fatalf("columns = %v", cols)
		}
		dest := []driver.Value{"unread"}
		err = raw.Next(dest)
		switch id {
		case 1:
			if payload, ok := dest[0].([]byte); err != nil || !ok || !bytes.Equal(payload, []byte{42}) {
				t.Fatalf("BLOB row = %v, err %v", dest, err)
			} else {
				payload[0] = 9
			}
		case 2:
			if err != nil || dest[0] != nil {
				t.Fatalf("NULL row = %v, err %v", dest, err)
			}
		case 3:
			if err != io.EOF {
				t.Fatalf("miss Next = %v, want EOF", err)
			}
		}
		if err := raw.Next(dest); err != io.EOF {
			t.Fatalf("terminal Next = %v, want EOF", err)
		}
		if err := raw.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkDriverCompletedSelect(b *testing.B) {
	db := openStreamingDriverDB(b, 64)
	if _, err := db.Exec(`CREATE UNIQUE INDEX completed_id ON stream_rows(id)`); err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name, query string
		want        int
	}{
		{"Point", `SELECT id FROM stream_rows WHERE id = 42`, 1},
		{"Limit1", `SELECT id FROM stream_rows LIMIT 1`, 1},
		{"Limit64", `SELECT id FROM stream_rows LIMIT 64`, 64},
		{"Empty", `SELECT id FROM stream_rows WHERE id = -1`, 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rows, err := db.QueryContext(b.Context(), tc.query)
				if err != nil {
					b.Fatal(err)
				}
				count := 0
				for rows.Next() {
					var id int64
					if err := rows.Scan(&id); err != nil {
						_ = rows.Close()
						b.Fatal(err)
					}
					count++
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
				if count != tc.want {
					b.Fatalf("rows = %d, want %d", count, tc.want)
				}
			}
		})
	}
}

func TestPagedScalarBlobOwnership(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "paged")
	cfgDB := storage.StorageConfig{Path: dir, Mode: storage.ModePagedIndex, MaxMemoryBytes: 2 << 20}
	writer, err := storage.OpenDB(cfgDB)
	if err != nil {
		t.Fatal(err)
	}
	// The selected column precedes other data in the overflow buffer.
	table := storage.NewTable("files", []storage.Column{
		{Name: "payload", Type: storage.BlobType},
		{Name: "id", Type: storage.IntType},
		{Name: "label", Type: storage.TextType},
	}, false)
	values := [][]byte{{42}, bytes.Repeat([]byte{7}, 96<<10), {}, nil}
	for i, value := range values {
		var payload any
		if value != nil {
			payload = value
		}
		table.Rows = append(table.Rows, []any{payload, i, "other column"})
	}
	if err := table.CreateSecondaryIndex("files_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	if err := writer.Put("default", table); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	cfgDB.ReadOnly = true
	db, err := storage.OpenDB(cfgDB)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c := &conn{srv: newServer(db, cfg{tenant: "default"}), tenant: "default"}
	for _, id := range []int{0, 1, 2, 3, 0, 1} {
		stmt, err := engine.NewParser("SELECT payload AS data FROM files WHERE id = " + strconv.Itoa(id)).ParseStatement()
		if err != nil {
			t.Fatal(err)
		}
		rows, err := c.queryStatement(t.Context(), stmt)
		if err != nil {
			t.Fatal(err)
		}
		if r, ok := rows.(*completedScalarRows); !ok || !r.owned {
			t.Fatalf("id %d: expected an owned scalar, got %T", id, rows)
		}
		dest := make([]driver.Value, 1)
		if err := rows.Next(dest); err != nil {
			t.Fatal(err)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if values[id] == nil {
			if dest[0] != nil {
				t.Fatal("SQL NULL became a BLOB")
			}
			continue
		}
		got, ok := dest[0].([]byte)
		if !ok || got == nil || !bytes.Equal(got, values[id]) || cap(got) != len(got) {
			t.Fatalf("id %d: invalid BLOB type, contents or capacity (%T, %d/%d)", id, dest[0], len(got), cap(got))
		}
		if len(got) > 0 {
			got[0] ^= 0xff // Must not affect another read, including inline pages.
		}
	}
}
