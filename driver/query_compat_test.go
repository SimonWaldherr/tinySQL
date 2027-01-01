package driver_test

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

func TestCompatibilityCorrelatedQueries(t *testing.T) {
	db := compatDB(t, "mem://")
	changed(t, db, 0, `CREATE TABLE teams(id INT PRIMARY KEY);
 CREATE TABLE tasks(id INT PRIMARY KEY, team INT, rank_no INT);`)
	changed(t, db, 3, "INSERT INTO teams VALUES (1),(2),(3)")
	changed(t, db, 3, "INSERT INTO tasks VALUES (10,1,1),(20,1,2),(30,2,2)")
	q := `SELECT t.id, (SELECT count(*) FROM tasks a WHERE a.team=t.id) AS n,
		(SELECT count(*) FROM tasks t WHERE t.team=1) AS shadowed
		FROM teams t GROUP BY t.id ORDER BY t.id`
	rows, err := db.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for i, want := range []int{2, 1, 0} {
		var id, n, shadowed int
		if !rows.Next() {
			t.Fatalf("missing team %d: %v", i+1, rows.Err())
		}
		if err := rows.Scan(&id, &n, &shadowed); err != nil || id != i+1 || n != want || shadowed != 2 {
			t.Fatalf("team %d counts %d/%d, expected %d/2: %v", id, n, shadowed, want, err)
		}
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("unexpected result: %v", rows.Err())
	}
	for _, test := range []struct {
		predicate string
		want      int
	}{
		{"EXISTS (SELECT 1 FROM tasks a WHERE a.team=t.id)", 2},
		{"NOT EXISTS (SELECT 1 FROM tasks a WHERE a.team=t.id)", 1},
		{"t.id IN (SELECT a.team FROM tasks a WHERE a.rank_no=t.id)", 2},
		{"EXISTS (SELECT 1 FROM tasks a WHERE EXISTS (SELECT 1 FROM tasks b WHERE b.team=t.id AND b.id=a.id))", 2},
	} {
		var got int
		err := db.QueryRow("SELECT count(*) FROM teams t WHERE " + test.predicate).Scan(&got)
		if err != nil || got != test.want {
			t.Errorf("%s: count %d want %d: %v", test.predicate, got, test.want, err)
		}
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM (SELECT t.id FROM teams t GROUP BY t.id HAVING t.id IN (SELECT a.team FROM tasks a WHERE a.rank_no=t.id)) matched").Scan(&n); err != nil || n != 2 {
		t.Errorf("grouped membership %d: %v", n, err)
	}
	if err := db.QueryRow("SELECT (SELECT count(*) FROM tasks a WHERE a.team=unbound.id) FROM teams t").Scan(&n); err == nil {
		t.Fatal("unknown outer alias resolved")
	}
}

func queryPlan(t *testing.T, db *sql.DB, sqlText string, args ...any) string {
	t.Helper()
	rows, err := db.Query("EXPLAIN QUERY PLAN "+sqlText, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if cols, err := rows.Columns(); err != nil || strings.Join(cols, ",") != "id,parent,notused,detail" {
		t.Fatalf("unexpected columns %v: %v", cols, err)
	}
	var out []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil || id != len(out)+1 || parent < 0 || parent >= id || unused != 0 || detail == "" {
			t.Fatalf("invalid step %d %d %d %q: %v", id, parent, unused, detail, err)
		}
		out = append(out, detail)
	}
	if rows.Err() != nil || len(out) == 0 {
		t.Fatalf("empty or incomplete plan: %v", rows.Err())
	}
	return strings.Join(out, " ")
}

func TestCompatibilityIndexPredicate(t *testing.T) {
	for _, mode := range []string{"wal", "disk"} {
		t.Run(mode, func(t *testing.T) {
			dsn := "file:" + filepath.Join(t.TempDir(), "jobs") + "?mode=" + mode
			db := compatDB(t, dsn)
			changed(t, db, 0, "CREATE TABLE jobs (id INT PRIMARY KEY, token TEXT, active INT, removed TEXT)")
			changed(t, db, 4, "INSERT INTO jobs VALUES (1,'a',1,NULL),(2,'a',0,NULL),(3,'a',1,'x'),(4,'a',NULL,NULL)")
			const filter = "active=1 AND removed IS NULL"
			changed(t, db, 0, "CREATE UNIQUE INDEX uq_live ON jobs(token) WHERE "+filter)
			const byKey = "SELECT id FROM jobs WHERE token='a'"
			if plan := queryPlan(t, db, byKey); strings.Contains(plan, "uq_live") {
				t.Fatal(plan)
			}
			if plan := queryPlan(t, db, byKey+" AND "+filter); !strings.Contains(plan, "uq_live") {
				t.Fatal(plan)
			}
			// Reuse a prepared query with values both inside and outside
			// the index predicate. A cached index-only plan would lose id 2.
			stmt, err := db.Prepare(byKey + " AND active=? AND removed IS NULL")
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			for i, want := range []int{1, 2, 1} {
				var id int
				if err := stmt.QueryRow(1 - i%2).Scan(&id); err != nil || id != want {
					t.Fatalf("prepared lookup %d returned %d, want %d: %v", i, id, want, err)
				}
			}
			queryPlan(t, db, "DELETE FROM jobs WHERE token=?", "a")
			var n int
			if err := db.QueryRow("SELECT COUNT(*) FROM jobs WHERE token='a'").Scan(&n); err != nil || n != 4 {
				t.Fatalf("plan executed or dropped rows: %d %v", n, err)
			}
			changed(t, db, 0, "INSERT OR IGNORE INTO jobs VALUES (5,'a',1,NULL)")
			changed(t, db, 1, "INSERT INTO jobs VALUES (6,'a',0,NULL) ON CONFLICT(token) WHERE active = 1 AND removed IS NULL DO NOTHING")
			changed(t, db, 0, "INSERT INTO jobs VALUES (7,'a',1,NULL) ON CONFLICT(token) WHERE active = 1 AND removed IS NULL DO NOTHING")
			for _, q := range []string{
				"UPDATE jobs SET active=1 WHERE id=2",
				"INSERT INTO jobs VALUES (7,'a',1,NULL) ON CONFLICT(token) WHERE active=0 AND removed IS NULL DO NOTHING",
				"ALTER TABLE jobs RENAME COLUMN active TO enabled",
				"INSERT INTO jobs VALUES (8,'b',1,NULL),(9,'b',1,NULL)",
			} {
				if _, err := db.Exec(q); err == nil {
					t.Fatalf("accepted %s", q)
				}
			}
			changed(t, db, 1, "INSERT INTO jobs VALUES (8,'b',1,NULL)")
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec("UPDATE jobs SET active=0 WHERE id=1"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec("UPDATE jobs SET active=1 WHERE id=2"); err != nil {
				t.Fatal(err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRow(byKey + " AND " + filter).Scan(&n); err != nil || n != 1 {
				t.Fatalf("rollback returned row %d: %v", n, err)
			}
			changed(t, db, 1, "UPDATE jobs SET removed='gone' WHERE id=1")
			changed(t, db, 1, "INSERT INTO jobs VALUES (2,'a',1,NULL) ON CONFLICT(id) DO UPDATE SET active=1")
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = compatDB(t, dsn)
			var ddl string
			if err := db.QueryRow("SELECT sql FROM sqlite_master WHERE name='uq_live'").Scan(&ddl); err != nil || !strings.Contains(ddl, filter) {
				t.Fatalf("missing predicate %q: %v", ddl, err)
			}
			if err := db.QueryRow(byKey + " AND " + filter).Scan(&n); err != nil || n != 2 {
				t.Fatalf("live row %d: %v", n, err)
			}
			changed(t, db, 0, "INSERT OR IGNORE INTO jobs VALUES (10,'a',1,NULL)")
			changed(t, db, 1, "DELETE FROM jobs WHERE id=2")
			changed(t, db, 1, "INSERT INTO jobs VALUES (10,'a',1,NULL)")
		})
	}
}

func TestCompatibilityIndexExpressions(t *testing.T) {
	db := compatDB(t, "mem://")
	changed(t, db, 0, "CREATE TABLE tasks (k TEXT, kind TEXT, score INT)")
	for _, predicate := range []string{"unknown_field=1", "other.kind IS NULL", "random()>1", "count(*)>0", "k IN (SELECT k FROM tasks)", "score > ?", "lower(random())='x'", "CURRENT_TIMESTAMP IS NOT NULL"} {
		if _, err := db.Exec("CREATE INDEX bad ON tasks(k) WHERE " + predicate); err == nil {
			t.Fatalf("accepted %q", predicate)
		}
	}
	if _, err := db.Exec("CREATE INDEX bad ON tasks(k) WHERE score > ?", 1); err == nil {
		t.Fatal("bound parameter stored in predicate")
	}
	stmt, err := db.Prepare("/* comment */ CREATE UNIQUE INDEX invalid_bound ON tasks(k) WHERE kind=:kind")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	if _, err := stmt.Exec(sql.Named("kind", "user")); err == nil {
		t.Fatal("prepared parameter stored in predicate")
	}
	changed(t, db, 0, "CREATE UNIQUE INDEX by_kind ON tasks(k) WHERE (lower(kind) IN ('a','b') AND score+1 >= 3) OR kind IS NULL")
	changed(t, db, 3, "INSERT INTO tasks VALUES ('key','A',1),('key','C',4),('key','B',2)")
	changed(t, db, 0, "INSERT OR IGNORE INTO tasks VALUES ('key',NULL,0)")
	changed(t, db, 0, "INSERT OR IGNORE INTO tasks VALUES ('key','a',2)")
	changed(t, db, 1, "UPDATE tasks SET score=0 WHERE kind='B'")
	changed(t, db, 1, "INSERT INTO tasks VALUES ('key',NULL,0)")
}
