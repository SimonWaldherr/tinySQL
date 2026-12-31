package engine

import (
	"errors"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func expectWriteDenied(t *testing.T, db *storage.DB, sql string, want error) {
	t.Helper()
	_, err := Execute(t.Context(), db, "default", mustParse(sql))
	if !errors.Is(err, want) {
		t.Fatalf("%s: got %v, want %v", sql, err, want)
	}
}

func TestTableAccess(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	execSQL(t, db, "CREATE TABLE roads (id INT PRIMARY KEY)")
	execSQL(t, db, "INSERT INTO roads VALUES (1)")
	execSQL(t, db, "CREATE INDEX roads_id ON roads (id)")
	execSQL(t, db, "CREATE TABLE log_rows (id INT PRIMARY KEY)")
	execSQL(t, db, "CREATE TABLE staging (id INT)")
	execSQL(t, db, "CREATE TRIGGER copy_road AFTER INSERT ON roads BEGIN INSERT INTO staging VALUES (NEW.id); END")
	execSQL(t, db, "INSERT CACHED INTO roads VALUES (2)")
	if err := db.RestrictTables("DEFAULT", storage.AccessReadOnly, "Roads"); err != nil {
		t.Fatal(err)
	}
	expectWriteDenied(t, db, "ANALYZE", storage.ErrReadOnlyStorage)
	execSQL(t, db, "ANALYZE staging")
	if err := db.RestrictTables("default", storage.AccessAppendOnly, "log_rows"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"INSERT INTO ROADS VALUES (2)", "INSERT CACHED INTO roads VALUES (2)", "FLUSH INSERTS INTO roads",
		"UPDATE roads SET id=2", "DELETE FROM roads", "ALTER TABLE roads ADD COLUMN n INT",
		"DROP TABLE roads", "DROP INDEX roads_id", "CREATE INDEX roads_id2 ON roads (id)",
		"EXPLAIN ANALYZE DELETE FROM roads", "ANALYZE roads", "DROP TRIGGER copy_road",
		"CREATE TRIGGER copy_road AFTER INSERT ON staging BEGIN INSERT INTO log_rows VALUES (NEW.id); END",
	} {
		expectWriteDenied(t, db, sql, storage.ErrReadOnlyStorage)
	}
	execSQL(t, db, "EXPLAIN DELETE FROM roads")
	execSQL(t, db, "INSERT INTO log_rows SELECT id FROM roads")
	execSQL(t, db, "INSERT INTO log_rows VALUES (1) ON CONFLICT (id) DO NOTHING")
	execSQL(t, db, "INSERT CACHED INTO log_rows VALUES (2)")
	execSQL(t, db, "FLUSH INSERTS INTO log_rows")
	for _, sql := range []string{"UPDATE log_rows SET id=2", "DELETE FROM log_rows", "DROP TABLE log_rows", "INSERT INTO log_rows VALUES (3) ON CONFLICT (id) DO UPDATE SET id=4"} {
		expectWriteDenied(t, db, sql, storage.ErrAppendOnly)
	}
	if len(execSQL(t, db, "SELECT * FROM log_rows").Rows) != 2 {
		t.Fatal("append failed")
	}
	if err := db.RestrictTables("default", storage.AccessAppendOnly, "roads"); err == nil {
		t.Fatal("relaxed read-only mode")
	}
	if db.TableAccess("other", "roads") != storage.AccessReadWrite {
		t.Fatal("rule leaked to another tenant")
	}
}

func TestTableAccessIndirect(t *testing.T) {
	for _, action := range []string{"CASCADE", "SET NULL"} {
		db := storage.NewDB()
		execSQL(t, db, "CREATE TABLE parent (id INT PRIMARY KEY)")
		execSQL(t, db, "CREATE TABLE child (pid INT REFERENCES parent(id) ON DELETE "+action+")")
		execSQL(t, db, "INSERT INTO parent VALUES (1),(2)")
		execSQL(t, db, "INSERT INTO child VALUES (1)")
		execSQL(t, db, "CREATE TABLE incoming (id INT)")
		execSQL(t, db, "CREATE TRIGGER copy_row AFTER INSERT ON incoming BEGIN INSERT INTO child VALUES (NEW.id); END")
		if err := db.RestrictTables("default", storage.AccessReadOnly, "child"); err != nil {
			t.Fatal(err)
		}
		execSQL(t, db, "DELETE FROM parent WHERE id=2")
		expectWriteDenied(t, db, "DELETE FROM parent WHERE id=1", storage.ErrReadOnlyStorage)
		expectWriteDenied(t, db, "ALTER TABLE parent RENAME COLUMN id TO new_id", storage.ErrReadOnlyStorage)
		if _, err := Execute(t.Context(), db, "default", mustParse("INSERT INTO incoming VALUES (1)")); err == nil {
			t.Fatal("trigger changed protected table")
		}
		if len(execSQL(t, db, "SELECT * FROM incoming").Rows) != 0 || len(execSQL(t, db, "SELECT * FROM child WHERE pid=1").Rows) != 1 || len(execSQL(t, db, "SELECT * FROM parent WHERE id=1").Rows) != 1 {
			t.Fatal("partial write after rollback")
		}
		db.Close()
	}
}
