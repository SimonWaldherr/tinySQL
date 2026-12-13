package driver

import (
	"database/sql"
	"fmt"
	"math"
	"strings"
	"testing"
)

func openSequenceDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("tinysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

type sequenceExecer interface {
	Exec(string, ...any) (sql.Result, error)
}

func sequenceExec(t *testing.T, db sequenceExecer, q string, args ...any) sql.Result {
	t.Helper()
	r, err := db.Exec(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return r
}

func checkSequenceResult(t *testing.T, r sql.Result, id, count int64) {
	t.Helper()
	if got, err := r.LastInsertId(); err != nil || got != id {
		t.Fatalf("LastInsertId = %d, %v, want %d", got, err, id)
	}
	if got, err := r.RowsAffected(); err != nil || got != count {
		t.Fatalf("RowsAffected = %d, %v, want %d", got, err, count)
	}
}

func TestAutoIncrementStatements(t *testing.T) {
	db := openSequenceDB(t, "mem://?tenant=ai_statements")
	sequenceExec(t, db, "CREATE TABLE items (label TEXT UNIQUE, id INTEGER PRIMARY KEY AUTOINCREMENT)")
	r := sequenceExec(t, db, "INSERT INTO items (label) VALUES ('a'),('b')")
	checkSequenceResult(t, r, 2, 2)
	checkSequenceResult(t, sequenceExec(t, db, "INSERT INTO items VALUES ('c',?),('d',NULL),('e',0)", int64(45)), 0, 3)
	checkSequenceResult(t, sequenceExec(t, db, "INSERT INTO items VALUES ('f',-5)"), -5, 1)
	checkSequenceResult(t, sequenceExec(t, db, "INSERT INTO items VALUES ('g',NULL),('a',?) ON CONFLICT DO NOTHING", 98), 47, 1)
	for _, tc := range []struct {
		q     string
		count int64
	}{
		{"INSERT INTO items (label) VALUES ('a') ON CONFLICT DO NOTHING", 0},
		{"INSERT INTO items (label) VALUES ('b') ON CONFLICT (label) DO UPDATE SET label='B'", 1},
	} {
		res := sequenceExec(t, db, tc.q)
		if id, err := res.LastInsertId(); err == nil {
			t.Fatalf("unexpected id %d", id)
		}
		if n, err := res.RowsAffected(); n != tc.count || err != nil {
			t.Fatalf("affected=%d, %v", n, err)
		}
	}
	var id int64
	if err := db.QueryRow("INSERT INTO items (label) VALUES (?) RETURNING id", "h").Scan(&id); err != nil || id != 48 {
		t.Fatalf("returning = %d, %v", id, err)
	}
	sequenceExec(t, db, "CREATE TABLE other (id INT PRIMARY KEY AUTOINCREMENT, value TEXT DEFAULT 'x')")
	checkSequenceResult(t, sequenceExec(t, db, "INSERT INTO other DEFAULT VALUES"), 1, 1)
	checkSequenceResult(t, sequenceExec(t, db, "INSERT INTO other (value) SELECT label FROM items WHERE id>45"), 4, 3)
	checkSequenceResult(t, r, 2, 2)
	var schema string
	if err := db.QueryRow("SELECT sql FROM sqlite_master WHERE name='items'").Scan(&schema); err != nil || !strings.Contains(schema, "AUTOINCREMENT") {
		t.Fatalf("schema = %q, %v", schema, err)
	}
}

func TestAutoIncrementRollback(t *testing.T) {
	db := openSequenceDB(t, "mem://?tenant=ai_rollback")
	sequenceExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, value TEXT UNIQUE)")
	const insert = "INSERT INTO items (value) VALUES (?)"
	checkSequenceResult(t, sequenceExec(t, db, insert, "a"), 1, 1)
	if _, err := db.Exec("INSERT INTO items VALUES (100,'b'),(NULL,'a')"); err == nil {
		t.Fatal("duplicate key accepted")
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	checkSequenceResult(t, sequenceExec(t, tx, insert, "b"), 2, 1)
	sequenceExec(t, tx, "SAVEPOINT here")
	sequenceExec(t, tx, "INSERT INTO items VALUES (100,'c')")
	sequenceExec(t, tx, "ROLLBACK TO here")
	checkSequenceResult(t, sequenceExec(t, tx, insert, "c"), 3, 1)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	checkSequenceResult(t, sequenceExec(t, db, insert, "b"), 2, 1)
	sequenceExec(t, db, "UPDATE items SET id=90 WHERE id=2")
	checkSequenceResult(t, sequenceExec(t, db, insert, "c"), 91, 1)
	for _, v := range []any{"abc", 2.5, "9223372036854775808", float64(1 << 63)} {
		if _, err := db.Exec("INSERT INTO items VALUES (?, 'bad')", v); err == nil {
			t.Fatalf("accepted id %v", v)
		}
	}
	checkSequenceResult(t, sequenceExec(t, db, "INSERT INTO items VALUES (?, 'last')", int64(math.MaxInt64)), math.MaxInt64, 1)
	sequenceExec(t, db, "DELETE FROM items")
	if _, err := db.Exec(insert, "overflow"); err == nil {
		t.Fatal("sequence overflow")
	}
}

func TestAutoIncrementTriggerAndCache(t *testing.T) {
	db := openSequenceDB(t, "mem://?tenant=ai_trigger")
	sequenceExec(t, db, "CREATE TABLE items (id INT PRIMARY KEY AUTOINCREMENT, value TEXT)")
	sequenceExec(t, db, "CREATE TABLE audit (id INT PRIMARY KEY AUTOINCREMENT, item_id INT)")
	sequenceExec(t, db, "INSERT INTO audit VALUES (99,0)")
	sequenceExec(t, db, "CREATE TRIGGER logged AFTER INSERT ON items BEGIN INSERT INTO audit (item_id) VALUES (NEW.id); END")
	sequenceExec(t, db, "INSERT CACHED INTO items (value) VALUES ('cached')")
	checkSequenceResult(t, sequenceExec(t, db, "INSERT INTO items (value) VALUES ('now')"), 1, 1)
	sequenceExec(t, db, "FLUSH INSERTS INTO items")
	var got int
	if err := db.QueryRow("SELECT item_id FROM audit WHERE id=101").Scan(&got); err != nil || got != 2 {
		t.Fatalf("trigger saw %d, %v", got, err)
	}
}

func TestAutoIncrementRecovery(t *testing.T) {
	for _, mode := range []string{"wal", "advancedwal", "paged_index", "disk", "json"} {
		t.Run(mode, func(t *testing.T) {
			dsn := func(dir string) string { return "file:" + dir + "/inv?tenant=default&mode=" + mode }
			dir := t.TempDir()
			db := openSequenceDB(t, dsn(dir))
			sequenceExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, value TEXT)")
			sequenceExec(t, db, "INSERT INTO items VALUES (20,'one')")
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			checkSequenceResult(t, sequenceExec(t, tx, "INSERT INTO items (value) VALUES ('two')"), 21, 1)
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			sequenceExec(t, db, "DELETE FROM items WHERE id=21")
			check := func(t *testing.T, dir string) {
				t.Helper()
				db := openSequenceDB(t, dsn(dir))
				var last int64
				if err := db.QueryRow("SELECT seq FROM sqlite_sequence WHERE name=?", "items").Scan(&last); err != nil || last != 21 {
					t.Fatalf("reopened sequence %d, %v", last, err)
				}
				checkSequenceResult(t, sequenceExec(t, db, "INSERT INTO items (value) VALUES ('three')"), 22, 1)
			}
			if mode == "wal" || mode == "advancedwal" {
				crash := t.TempDir()
				copyDBFilesForCrash(t, dir, crash)
				t.Run("replay", func(t *testing.T) { check(t, crash) })
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			check(t, dir)
		})
	}
}

func TestAutoIncrementPreparedConcurrent(t *testing.T) {
	db := openSequenceDB(t, "mem://?tenant=ai_prepared")
	db.SetMaxOpenConns(4)
	sequenceExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, value INTEGER)")
	stmt, err := db.Prepare("INSERT INTO items (value) VALUES (?)")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	const n = 40
	type pair struct {
		value int
		id    int64
		err   error
	}
	done := make(chan pair, n)
	for i := range n {
		go func() {
			r, err := stmt.Exec(i)
			p := pair{value: i, err: err}
			if err == nil {
				p.id, p.err = r.LastInsertId()
			}
			done <- p
		}()
	}
	for range n {
		p := <-done
		if p.err != nil {
			t.Error(p.err)
			continue
		}
		var v int
		if err := db.QueryRow("SELECT value FROM items WHERE id=?", p.id).Scan(&v); err != nil || v != p.value {
			t.Errorf("id %d maps to %d instead of %d: %v", p.id, v, p.value, err)
		}
	}
}

func BenchmarkAutoIncrement(b *testing.B) {
	for _, auto := range []bool{false, true} {
		b.Run(fmt.Sprintf("auto=%t", auto), func(b *testing.B) {
			db, err := sql.Open("tinysql", "mem://?tenant=bench_seq")
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			suffix := ""
			if auto {
				suffix = " AUTOINCREMENT"
			}
			if _, err := db.Exec("CREATE TABLE items (id INTEGER PRIMARY KEY" + suffix + ", value TEXT)"); err != nil {
				b.Fatal(err)
			}
			stmt, err := db.Prepare("INSERT INTO items VALUES (?, 'x')")
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Close()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 1; i <= b.N; i++ {
				var id any
				if !auto {
					id = i
				}
				r, err := stmt.Exec(id)
				if err != nil {
					b.Fatal(err)
				}
				if auto {
					if got, err := r.LastInsertId(); err != nil || got != int64(i) {
						b.Fatalf("id=%d err=%v", got, err)
					}
				}
			}
		})
	}
}
