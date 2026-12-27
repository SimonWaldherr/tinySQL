package engine

import (
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestOnConflictChainChoosesFirstTargetPerRow(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	run := func(q string) *ResultSet {
		t.Helper()
		return mustExec(t, db, t.Context(), q)
	}
	run("CREATE TABLE features (id INT PRIMARY KEY, source TEXT, code TEXT, alias TEXT UNIQUE, n INT)")
	run("CREATE UNIQUE INDEX feature_code ON features (source, code)")
	run("INSERT INTO features VALUES (1, 'a', 'x', 'one', 10), (2, 'b', 'x', 'two', 20)")
	res := run(`INSERT INTO features VALUES
		(1, 'b', 'x', 'both', 3),
		(1, 'b', 'x', 'skip', 0),
		(3, 'b', 'x', 'update', 5),
		(4, 'c', 'z', 'two', 5),
		(5, 'c', 'z', 'new', 6)
		ON CONFLICT (id) DO UPDATE SET n = excluded.n WHERE excluded.n > 0
		ON CONFLICT (source, code) DO UPDATE SET n = n + excluded.n
		ON CONFLICT DO NOTHING
		RETURNING id, n`)
	want := []Row{{"id": 1, "n": 3}, {"id": 2, "n": 25}, {"id": 5, "n": 6}}
	if !reflect.DeepEqual(res.Rows, want) {
		t.Fatalf("RETURNING %v, want %v", res.Rows, want)
	}
	if got := run("SELECT id,n FROM features ORDER BY id"); !reflect.DeepEqual(got.Rows, want) {
		t.Fatalf("stored %v, want %v", got.Rows, want)
	}
	res = run(`INSERT INTO features (id,source,code,n) VALUES (1,'b','x',7)
		ON CONFLICT (source, code) DO UPDATE SET n = excluded.n
		ON CONFLICT (id) DO NOTHING RETURNING id, n`)
	if !reflect.DeepEqual(res.Rows, []Row{{"id": 2, "n": 7}}) {
		t.Fatalf("reversed targets returned %v", res.Rows)
	}
}

func TestOnConflictChainValidationAndRollback(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	run := func(q string) *ResultSet {
		t.Helper()
		return mustExec(t, db, t.Context(), q)
	}
	run("CREATE TABLE features (id INT PRIMARY KEY, code TEXT UNIQUE, n INT CHECK (n >= 0))")
	run("INSERT INTO features VALUES (1,'a',1), (2,'b',2)")
	original := run("SELECT * FROM features ORDER BY id")
	const chain = " ON CONFLICT (id) DO NOTHING ON CONFLICT (code) DO UPDATE SET n = excluded.n"
	for _, triggers := range []bool{false, true} {
		if triggers {
			run("CREATE TABLE audit (n INT)")
			run("CREATE TRIGGER feature_change AFTER UPDATE ON features BEGIN INSERT INTO audit VALUES (NEW.n); END")
		}
		for _, q := range []string{
			"INSERT INTO features VALUES (3,'a',3), (4,'c',4), (1,'d',-1)" + chain,
			"INSERT INTO features VALUES (3,'a',3) ON CONFLICT (id) DO NOTHING ON CONFLICT (code) DO UPDATE SET id = 2 ON CONFLICT DO NOTHING",
			"INSERT INTO features VALUES (1,'a',3)" + chain + " ON CONFLICT (n) DO NOTHING",
			"INSERT INTO features VALUES (3,'a',3) ON CONFLICT (id) DO NOTHING ON CONFLICT (id) DO UPDATE SET n = 2",
		} {
			if _, err := Execute(t.Context(), db, "default", mustParse(q)); err == nil {
				t.Fatalf("expected error for %s", q)
			}
			if got := run("SELECT * FROM features ORDER BY id"); !reflect.DeepEqual(got.Rows, original.Rows) {
				t.Fatalf("failed rollback for %s: %v", q, got.Rows)
			}
		}
		if triggers {
			if rows := run("SELECT * FROM audit").Rows; len(rows) != 0 {
				t.Fatalf("audit after rollback: %v", rows)
			}
			run("INSERT INTO features VALUES (3,'a',9)" + chain)
			if rows := run("SELECT * FROM audit").Rows; len(rows) != 1 || rows[0]["n"] != 9 {
				t.Fatalf("audit after update: %v", rows)
			}
		}
	}
	if _, err := NewParser("INSERT INTO features VALUES (1,'a',1) ON CONFLICT DO NOTHING ON CONFLICT (id) DO NOTHING").ParseStatement(); err == nil {
		t.Fatal("accepted a non-final untargeted conflict clause")
	}
}
