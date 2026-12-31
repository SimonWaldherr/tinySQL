package driver

import (
	"errors"
	"path/filepath"
	"testing"

	tinysql "github.com/SimonWaldherr/tinySQL"
)

func TestDriverAppendOnly(t *testing.T) {
	cfg := DefaultOpenConfig()
	cfg.AppendOnly = true
	db, err := OpenWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("CREATE TABLE events (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec("INSERT INTO events VALUES (?)", 1); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec("UPDATE events SET id=2"); !errors.Is(err, tinysql.ErrAppendOnly) {
		t.Fatalf("update: %v", err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("DELETE FROM events"); !errors.Is(err, tinysql.ErrAppendOnly) {
		t.Fatalf("delete: %v", err)
	}
	var id int
	if err = db.QueryRow("SELECT id FROM events").Scan(&id); err != nil || id != 1 {
		t.Fatalf("id=%d err=%v", id, err)
	}
	cfg.ReadOnly = true
	if _, err = cfg.DSN(); err == nil {
		t.Fatal("accepted conflicting modes")
	}
}

func TestOpenTableAccess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	cfg := tinysql.StorageConfig{Path: path, Mode: tinysql.ModeDisk}
	seed, err := tinysql.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"CREATE TABLE tiles (id INT)", "CREATE TABLE events (id INT)", "INSERT INTO tiles VALUES (1)"} {
		stmt, err := tinysql.ParseSQL(q)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = tinysql.Execute(t.Context(), seed, "default", stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err = seed.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.TableAccess = map[tinysql.TableRef]tinysql.AccessMode{
		{Tenant: "DEFAULT", Table: "tiles"}:  tinysql.AccessReadOnly,
		{Tenant: "default", Table: "events"}: tinysql.AccessAppendOnly,
	}
	handle, err := tinysql.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	clear(cfg.TableAccess)
	db, err := OpenWithDB(handle)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("INSERT INTO tiles VALUES (2)"); !errors.Is(err, tinysql.ErrReadOnlyStorage) {
		t.Fatalf("read-only insert: %v", err)
	}
	if _, err = db.Exec("INSERT INTO events VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("DELETE FROM events"); !errors.Is(err, tinysql.ErrAppendOnly) {
		t.Fatalf("delete: %v", err)
	}
	var id int
	if err = db.QueryRow("SELECT id FROM tiles").Scan(&id); err != nil || id != 1 {
		t.Fatalf("read: %d %v", id, err)
	}
}

func TestRestrictDuringTransaction(t *testing.T) {
	t.Run("table", func(t *testing.T) {
		testAccessConflict(t, func(db *tinysql.DB) {
			if err := db.RestrictTables("default", tinysql.AccessReadOnly, "t"); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("database", func(t *testing.T) {
		testAccessConflict(t, func(db *tinysql.DB) { db.SetReadOnly(true) })
	})
}

func testAccessConflict(t *testing.T, restrict func(*tinysql.DB)) {
	t.Helper()
	handle := tinysql.NewDB()
	defer handle.Close()
	db, err := OpenWithDB(handle)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("CREATE TABLE t (id INT)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	restrict(handle)
	if err = tx.Commit(); !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("commit: %v", err)
	}
	var n int
	if err = db.QueryRow("SELECT COUNT(*) FROM t").Scan(&n); err != nil || n != 0 {
		t.Fatalf("published stale changes: %d %v", n, err)
	}
}
