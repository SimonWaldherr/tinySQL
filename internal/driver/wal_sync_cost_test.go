package driver

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

const syncUpsert = "INSERT INTO sync_test (id, val) VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET val = excluded.val"

func syncTestDB(t testing.TB, mode string) (*sql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	db, err := sql.Open("tinysql", "file:"+path+"?tenant=default&mode="+mode)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	db.SetMaxOpenConns(1)
	if _, err = db.Exec("CREATE TABLE sync_test (id INTEGER PRIMARY KEY, val TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(syncUpsert, 1, "first"); err != nil {
		t.Fatal(err)
	}
	return db, path
}

// Real file-backed autocommits, including the default durability barrier.
func BenchmarkWALSingleWrite(b *testing.B) {
	for _, mode := range []string{"wal", "advancedwal"} {
		for _, op := range []string{"SameUpsert", "ChangedUpsert", "Miss", "InsertWide"} {
			b.Run(mode+"/"+op, func(b *testing.B) {
				db, _ := syncTestDB(b, mode)
				if op == "InsertWide" {
					tx, err := db.Begin()
					if err != nil {
						b.Fatal(err)
					}
					for i := range 64 {
						if _, err := tx.Exec(fmt.Sprintf("CREATE TABLE other%d (id INTEGER)", i)); err != nil {
							b.Fatal(err)
						}
					}
					if err := tx.Commit(); err != nil {
						b.Fatal(err)
					}
				}
				i := 2
				values := [2]string{"a", "b"}
				for b.Loop() {
					var err error
					switch op {
					case "SameUpsert":
						_, err = db.Exec(syncUpsert, 1, "first")
					case "ChangedUpsert":
						_, err = db.Exec(syncUpsert, 1, values[i%2])
					case "Miss":
						_, err = db.Exec("DELETE FROM sync_test WHERE id = ?", -1)
					case "InsertWide":
						_, err = db.Exec("INSERT INTO sync_test (id,val) VALUES (?,?)", i, "new")
					}
					if err != nil {
						b.Fatal(err)
					}
					i++
				}
			})
		}
	}
}

func TestWALSingleWrite(t *testing.T) {
	for _, mode := range []string{"wal", "advancedwal"} {
		t.Run(mode, func(t *testing.T) {
			db, path := syncTestDB(t, mode)
			position := func() int64 {
				t.Helper()
				if mode == "wal" {
					info, err := os.Stat(path + ".wal")
					if err != nil {
						t.Fatal(err)
					}
					return info.Size()
				}
				c, err := db.Conn(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				var pos int64
				if err := c.Raw(func(raw any) error {
					pos = int64(raw.(*conn).srv.db.AdvancedWAL().GetNextLSN())
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				return pos
			}
			before := position()
			res, err := db.Exec(syncUpsert, 1, "first")
			if err != nil {
				t.Fatal(err)
			}
			if n, err := res.RowsAffected(); err != nil || n != 1 {
				t.Fatalf("matched upsert: %d, %v", n, err)
			}
			var val string
			if err := db.QueryRow(syncUpsert+" RETURNING val", 1, "first").Scan(&val); err != nil || val != "first" {
				t.Fatalf("returning: %q, %v", val, err)
			}
			for _, q := range []string{
				"UPDATE sync_test SET val=val WHERE id=1",
				"DELETE FROM sync_test WHERE id=2",
				"UPDATE sync_test SET val='none' WHERE id=2",
				"INSERT INTO sync_test VALUES (1,'other') ON CONFLICT(id) DO NOTHING",
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			if got := position(); got != before {
				t.Fatalf("empty statements advanced WAL from %d to %d", before, got)
			}
			if _, err := db.Exec(syncUpsert, 1, "changed"); err != nil {
				t.Fatal(err)
			}
			if got := position(); got <= before {
				t.Fatal("real change missing from WAL")
			}
			// Recover a copy taken before Close can sync more data or write
			// a shutdown checkpoint. No writer is active during this copy.
			dir := t.TempDir()
			if err := os.CopyFS(dir, os.DirFS(filepath.Dir(path))); err != nil {
				t.Fatal(err)
			}
			reopened, err := sql.Open("tinysql", "file:"+filepath.Join(dir, filepath.Base(path))+"?tenant=default&mode="+mode)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if err := reopened.QueryRow("SELECT val FROM sync_test WHERE id=1").Scan(&val); err != nil || val != "changed" {
				t.Fatalf("after recovery: %q, %v", val, err)
			}
		})
	}
}

func TestWALIdenticalUpsertWithTrigger(t *testing.T) {
	for _, mode := range []string{"wal", "advancedwal"} {
		t.Run(mode, func(t *testing.T) {
			db, path := syncTestDB(t, mode)
			for _, q := range []string{
				"CREATE TABLE history (id INTEGER)",
				"CREATE TRIGGER record_hit AFTER UPDATE ON sync_test BEGIN INSERT INTO history VALUES (NEW.id); END",
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db.Exec(syncUpsert, 1, "first"); err != nil {
				t.Fatal(err)
			}
			reopened := reopenWAL(t, db, "file:"+path+"?tenant=default&mode="+mode)
			defer reopened.Close()
			var hits int
			if err := reopened.QueryRow("SELECT COUNT(*) FROM history WHERE id=1").Scan(&hits); err != nil || hits != 1 {
				t.Fatalf("trigger writes: %d, %v", hits, err)
			}
		})
	}
}

func TestWALIdenticalUpsertConflict(t *testing.T) {
	for _, mode := range []string{"wal", "advancedwal"} {
		t.Run(mode, func(t *testing.T) {
			db, _ := syncTestDB(t, mode)
			db.SetMaxOpenConns(2)
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.Exec(syncUpsert, 1, "first"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(syncUpsert, 1, "second"); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); !errors.Is(err, ErrTransactionConflict) {
				t.Fatalf("expected transaction conflict, got %v", err)
			}
		})
	}
}
