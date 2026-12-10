package main

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"

	tinysql "github.com/SimonWaldherr/tinySQL"
)

func TestExternalExportRollbackAndCancellation(t *testing.T) {
	dst := migrationSource(t)
	if _, err := dst.Exec(`CREATE TABLE target (id INTEGER PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}
	rs := &tinysql.ResultSet{Cols: []string{"ID", "Name"}, Rows: []tinysql.Row{{"id": 1, "name": "a"}, {"id": 1, "name": "duplicate"}}}
	n, err := exportToExternalContext(t.Context(), dst, "sqlite", rs, "target", false)
	if err == nil || n != 0 {
		t.Fatalf("rolled back count=%d err=%v", n, err)
	}
	var count int
	if err := dst.QueryRow(`SELECT COUNT(*) FROM target`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("partial transaction: %d %v", count, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if n, err := exportToExternalContext(ctx, dst, "sqlite", rs, "new_table", true); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %d %v", n, err)
	}
	if err := dst.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE name='new_table'`).Scan(&count); err != nil || count != 0 {
		t.Fatal("created table after cancellation")
	}
	rs.Rows[1]["id"] = 2
	if n, err := exportToExternalContext(t.Context(), dst, "sqlite", rs, "target", false); err != nil || n != 2 {
		t.Fatalf("export: %d %v", n, err)
	}
	var name string
	if err := dst.QueryRow(`SELECT name FROM target WHERE id=1`).Scan(&name); err != nil || name != "a" {
		t.Fatalf("reused argument buffer: %q %v", name, err)
	}
}

func TestSQLiteExportBatchesPreserveRowsAndRollback(t *testing.T) {
	dst := migrationSource(t)
	if _, err := dst.Exec(`CREATE TABLE target (id INTEGER PRIMARY KEY, "Note" TEXT, data BLOB)`); err != nil {
		t.Fatal(err)
	}
	src := tinysql.NewDB()
	defer src.Close()
	table := tinysql.NewTable("source", []tinysql.Column{
		{Name: "id", Type: tinysql.IntType}, {Name: "Note", Type: tinysql.TextType}, {Name: "data", Type: tinysql.BlobType},
	}, false)
	for i := range 135 {
		table.Rows = append(table.Rows, []any{i, fmt.Sprint(i), []byte{0xff, byte(i)}})
	}
	if err := src.Put("default", table); err != nil {
		t.Fatal(err)
	}
	stmt, err := tinysql.ParseSQL(`SELECT * FROM source`)
	if err != nil {
		t.Fatal(err)
	}
	// A constraint error after two full batches must undo the earlier writes.
	table.Rows[134][0] = 3
	if count, err := exportExternalQuery(t.Context(), src, "default", stmt, dst, "sqlite", "target", false); err == nil || count != 0 {
		t.Fatalf("failed export count=%d, error=%v", count, err)
	}
	var count int
	if err := dst.QueryRow(`SELECT COUNT(*) FROM target`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("partial export count=%d, error=%v", count, err)
	}
	table.Rows[134][0] = 134
	if count, err := exportExternalQuery(t.Context(), src, "default", stmt, dst, "sqlite", "target", false); err != nil || count != len(table.Rows) {
		t.Fatalf("export count=%d, error=%v", count, err)
	}
	var matched int
	if err := dst.QueryRow(`SELECT COUNT(*) FROM target WHERE "Note" = CAST(id AS TEXT) AND hex(data) = printf('FF%02X', id)`).Scan(&matched); err != nil || matched != len(table.Rows) {
		t.Fatalf("matching row count=%d, error=%v", matched, err)
	}
}

func TestSQLiteExportRollsBackOnSourceError(t *testing.T) {
	dst := migrationSource(t)
	want := errors.New("source read failed")
	count, err := exportSQLiteRows(t.Context(), dst, "target", []string{"id"}, true, func(yield func(tinysql.Row, error) bool) {
		for i := range 100 {
			if !yield(tinysql.Row{"id": i}, nil) {
				return
			}
		}
		yield(nil, want)
	})
	if count != 0 || !errors.Is(err, want) {
		t.Fatalf("export count=%d, error=%v", count, err)
	}
	if err := dst.QueryRow(`SELECT COUNT(*) FROM sqlite_schema WHERE name='target'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("table was kept after source error: count=%d, error=%v", count, err)
	}
}

func TestSQLiteExportBindsExactDecimalValues(t *testing.T) {
	dst := migrationSource(t)
	if _, err := dst.Exec(`CREATE TABLE target (id INTEGER, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	result := &tinysql.ResultSet{Cols: []string{"id", "value"}, Rows: []tinysql.Row{
		{"id": 0, "value": *big.NewRat(-1, 8)},
		{"id": 1, "value": big.NewRat(2, 3)},
		{"id": 2, "value": (*big.Rat)(nil)},
	}}
	if n, err := exportToExternalContext(t.Context(), dst, "sqlite", result, "target", false); n != 3 || err != nil {
		t.Fatalf("export count=%d, error=%v", n, err)
	}
	for i, want := range []string{"-0.125", "2/3", "<NULL>"} {
		var value string
		if err := dst.QueryRow(`SELECT COALESCE(value, '<NULL>') FROM target WHERE id = ?`, i).Scan(&value); err != nil || value != want {
			t.Fatalf("row %d: value=%q, want %q, error=%v", i, value, want, err)
		}
	}
}
