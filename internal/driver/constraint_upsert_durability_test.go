// Durability of ON CONFLICT ... DO UPDATE and CHECK constraints across a
// restart. An upsert that only updates existing rows changes no row count, so
// it must still mark those rows for the WAL and the checkpoint; CHECK metadata
// has to survive the reopen for later writes to be validated the same way.
package driver

import (
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func inventoryRows(t *testing.T, q savepointQuerier) []string {
	t.Helper()
	rows, err := q.Query(`SELECT id, qty, note FROM inv`)
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var id, qty int
		var note string
		if err := rows.Scan(&id, &qty, &note); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, fmt.Sprintf("%d:%d:%s", id, qty, note))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

func TestUpsertAndCheckConstraintsSurviveRestart(t *testing.T) {
	for _, mode := range savepointWALModes {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			dsn := "file:" + dir + "/inv?tenant=default&mode=" + mode

			db, err := sql.Open("tinysql", dsn)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			mustExec := func(q string) {
				t.Helper()
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("exec %q: %v", q, err)
				}
			}
			mustExec(`CREATE TABLE inv (
				id INT PRIMARY KEY,
				sku TEXT UNIQUE,
				qty INT NOT NULL CHECK (qty >= 0),
				note TEXT
			)`)
			mustExec(`INSERT INTO inv VALUES (1, 'A1', 10, 'init'), (2, 'B2', 20, 'second')`)
			mustExec(`CREATE INDEX inv_note ON inv(note)`)

			// Updates only: no row is inserted, so only the dirty-row bookkeeping
			// tells the WAL that anything changed.
			mustExec(`INSERT INTO inv VALUES (1, 'A1', 5, 'restock')
				ON CONFLICT (id) DO UPDATE SET qty = inv.qty + excluded.qty, note = excluded.note`)
			// Mixed insert and update in one statement.
			mustExec(`INSERT INTO inv VALUES (3, 'C3', 7, 'new'), (2, 'B2', 1, 'bump')
				ON CONFLICT (id) DO UPDATE SET qty = inv.qty + excluded.qty, note = excluded.note`)
			// Targeted DO NOTHING leaves the existing row alone.
			mustExec(`INSERT INTO inv VALUES (3, 'C3', 999, 'ignored') ON CONFLICT (id) DO NOTHING`)

			want := []string{"1:15:restock", "2:21:bump", "3:7:new"}
			failReturning, err := db.Prepare(`INSERT INTO inv VALUES (?, ?, 1, 'bad')
				ON CONFLICT (id) DO UPDATE SET note = excluded.note RETURNING missing`)
			if err != nil {
				t.Fatal(err)
			}
			defer failReturning.Close()
			for _, id := range []int{1, 4} {
				var value any
				if err := failReturning.QueryRow(id, fmt.Sprintf("%d-rejected", id)).Scan(&value); err == nil || !strings.Contains(err.Error(), "missing") {
					t.Fatalf("expected RETURNING error for id %d, got %v", id, err)
				}
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			var value any
			if err := tx.Stmt(failReturning).QueryRow(1, "A1").Scan(&value); err == nil || !strings.Contains(err.Error(), "missing") {
				t.Fatalf("expected RETURNING error in transaction, got %v", err)
			}
			if got := inventoryRows(t, tx); !reflect.DeepEqual(got, want) {
				t.Fatalf("transaction rows after failed UPSERT = %v, want %v", got, want)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			assertInventoryNotes(t, db)
			if live := inventoryRows(t, db); !reflect.DeepEqual(live, want) {
				t.Fatalf("live rows = %v, want %v", live, want)
			}

			// Crash copy first: opening it replays the WAL that carries the
			// upserts. The clean restart below reads the checkpoint instead.
			crashDir := t.TempDir()
			copyDBFilesForCrash(t, dir, crashDir)
			if err := db.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}

			crashed, err := sql.Open("tinysql", "file:"+crashDir+"/inv?tenant=default&mode="+mode)
			if err != nil {
				t.Fatalf("open crash copy: %v", err)
			}
			defer crashed.Close()
			if got := inventoryRows(t, crashed); !reflect.DeepEqual(got, want) {
				t.Fatalf("rows replayed from the WAL = %v, want %v", got, want)
			}
			assertInventoryNotes(t, crashed)
			assertInventoryChecksEnforced(t, crashed, want)

			reopened, err := sql.Open("tinysql", dsn)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer reopened.Close()
			if got := inventoryRows(t, reopened); !reflect.DeepEqual(got, want) {
				t.Fatalf("rows after clean restart = %v, want %v", got, want)
			}
			assertInventoryChecksEnforced(t, reopened, want)
		})
	}
}

func assertInventoryNotes(t *testing.T, db *sql.DB) {
	t.Helper()
	var id int
	if err := db.QueryRow(`SELECT id FROM inv WHERE note = 'restock'`).Scan(&id); err != nil || id != 1 {
		t.Fatalf("lookup original note = %d, %v", id, err)
	}
	if err := db.QueryRow(`SELECT id FROM inv WHERE note = 'bad'`).Scan(&id); err != sql.ErrNoRows {
		t.Fatalf("lookup failed UPSERT note: got %v, want no rows", err)
	}
}

// assertInventoryChecksEnforced confirms the CHECK clause still rejects plain
// and upsert writes, and that rejected writes leave the rows untouched.
func assertInventoryChecksEnforced(t *testing.T, db *sql.DB, want []string) {
	t.Helper()
	if _, err := db.Exec(`INSERT INTO inv VALUES (4, 'D4', -1, 'x')`); err == nil || !strings.Contains(err.Error(), "CHECK constraint failed") {
		t.Fatalf("INSERT violating CHECK: got %v", err)
	}
	if _, err := db.Exec(`INSERT INTO inv VALUES (1, 'A1', -100, 'x')
		ON CONFLICT (id) DO UPDATE SET qty = excluded.qty`); err == nil || !strings.Contains(err.Error(), "CHECK constraint failed") {
		t.Fatalf("upsert violating CHECK: got %v", err)
	}
	if got := inventoryRows(t, db); !reflect.DeepEqual(got, want) {
		t.Fatalf("rejected writes changed rows: %v", got)
	}
}
