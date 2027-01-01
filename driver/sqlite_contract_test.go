package driver_test

import (
	"database/sql"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	tiny "github.com/SimonWaldherr/tinySQL/driver"
)

func compatDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := tiny.Open(dsn)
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

func changed(t *testing.T, db *sql.DB, n int64, q string, args ...any) {
	t.Helper()
	result, err := db.Exec(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	if got, err := result.RowsAffected(); err != nil || got != n {
		t.Fatalf("%s changed %d, want %d: %v", q, got, n, err)
	}
}

func TestCompatibilityConstraints(t *testing.T) {
	db := compatDB(t, "mem://")
	changed(t, db, 0, `CREATE TABLE grants (org TEXT, usr TEXT NOT NULL, role TEXT CHECK(role!='bad'), UNIQUE(org,usr));
 CREATE UNIQUE INDEX uq ON grants(role) WHERE role != '';`)
	changed(t, db, 2, `INSERT OR IGNORE INTO grants VALUES ('a','u',''),('a','u','x'),('b','u',''),('a',NULL,'y'),('b','v','bad')`)
	changed(t, db, 0, `INSERT INTO grants VALUES ('a','u','z') ON CONFLICT DO NOTHING`)
	changed(t, db, 2, `INSERT INTO grants VALUES (NULL,'u',''),(NULL,'u','')`)
	changed(t, db, 1, `INSERT INTO grants VALUES ('a','u','reader') ON CONFLICT(org,usr) DO UPDATE SET role=excluded.role`)
	changed(t, db, 0, `INSERT INTO grants VALUES ('c','u','reader') ON CONFLICT(role) WHERE role != '' DO NOTHING`)
	if _, err := db.Exec("INSERT INTO grants VALUES ('d','e','reader') ON CONFLICT(role) DO NOTHING"); err == nil {
		t.Fatal("unqualified conflict target selected partial index")
	}
	if _, err := db.Exec("UPDATE grants SET role='reader' WHERE org='b'"); err == nil {
		t.Fatal("conflicting update succeeded")
	}
	changed(t, db, 1, `UPDATE grants SET role='' WHERE org='a'`)
	changed(t, db, 1, `INSERT INTO grants VALUES ('c','u','reader')`)
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM grants WHERE role=''").Scan(&count); err != nil || count != 4 {
		t.Fatalf("incomplete scan %d %v", count, err)
	}
	changed(t, db, 1, `DELETE FROM grants WHERE org='b'`)
	changed(t, db, 0, `INSERT OR IGNORE INTO grants VALUES ('d','u','reader')`)
	if _, err := db.Exec(`CREATE INDEX unsupported ON grants(org) WHERE random() > 0`); err == nil {
		t.Fatal("unsupported filter accepted")
	}
}

func TestCompatibilityReopen(t *testing.T) {
	dsn := "file://" + filepath.Join(t.TempDir(), "events.db") + "?autosave=1"
	db := compatDB(t, dsn)
	changed(t, db, 0, `CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, org TEXT, token TEXT, stamp TEXT DEFAULT CURRENT_TIMESTAMP, UNIQUE(org,token))`)
	changed(t, db, 2, `INSERT INTO events(org,token) VALUES ('a',NULL),('a',NULL)`)
	changed(t, db, 0, `CREATE UNIQUE INDEX events_token ON events(token) WHERE token IS NOT NULL`)
	changed(t, db, 0, `ALTER TABLE events ADD COLUMN state TEXT NOT NULL DEFAULT 'new'`)
	if _, err := db.Exec("ALTER TABLE events ADD COLUMN state TEXT"); err == nil || !strings.Contains(err.Error(), "duplicate column") {
		t.Fatalf("duplicate column: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO events(org,token) VALUES ('a','undo')"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db = compatDB(t, dsn)
		var count int
		if err := db.QueryRow("SELECT COUNT(*) FROM events WHERE state='new'").Scan(&count); err != nil || count != 2+i {
			t.Fatalf("round %d count %d %v", i, count, err)
		}
		var stamp string
		if err := db.QueryRow("SELECT stamp FROM events LIMIT 1").Scan(&stamp); err != nil {
			t.Fatal(err)
		}
		if _, err := time.Parse(time.DateTime, stamp); err != nil {
			t.Fatal(err)
		}
		var seq, unique, partial int
		var name, origin string
		if err := db.QueryRow("PRAGMA index_list(events)").Scan(&seq, &name, &unique, &origin, &partial); err != nil || partial != 1 || unique != 1 {
			t.Fatalf("index metadata %s %d %v", name, partial, err)
		}
		changed(t, db, int64(1-i), `INSERT INTO events(org,token) VALUES (?,?) ON CONFLICT(token) WHERE token IS NOT NULL DO NOTHING`, "a", "undo")
	}
}

func TestCompatibilityConcurrentCreate(t *testing.T) {
	db := compatDB(t, "mem://")
	changed(t, db, 0, `CREATE TABLE docs (workspace TEXT, id TEXT, body TEXT, PRIMARY KEY(workspace,id))`)
	var wg sync.WaitGroup
	wins := make(chan int64, 16)
	for i := 0; i < cap(wins); i++ {
		wg.Go(func() {
			r, err := db.Exec("INSERT OR IGNORE INTO docs VALUES (?, ?, ?)", "a", "b", "sample")
			if err != nil {
				t.Error(err)
				return
			}
			n, err := r.RowsAffected()
			if err != nil {
				t.Error(err)
			}
			wins <- n
		})
	}
	wg.Wait()
	close(wins)
	var total int64
	for n := range wins {
		total += n
	}
	if total != 1 {
		t.Fatalf("%d winners", total)
	}
}

func TestCompatibilityAggregation(t *testing.T) {
	db := compatDB(t, "mem://")
	changed(t, db, 0, "CREATE TABLE members(team TEXT,role TEXT); CREATE INDEX by_team ON members(team,role DESC);")
	changed(t, db, 4, "INSERT INTO members VALUES ('a','admin'),('a','admin'),('a',NULL),('a','user')")
	var roles string
	if err := db.QueryRow("SELECT GROUP_CONCAT(DISTINCT role) FROM members GROUP BY team").Scan(&roles); err != nil || roles != "admin,user" {
		t.Fatalf("roles=%q: %v", roles, err)
	}
	if _, err := db.Exec("CREATE TABLE bad(id INT); DELETE FROM members"); err == nil {
		t.Fatal("accepted mixed batch")
	}
	changed(t, db, 0, "CREATE TABLE bad(id INT)")
}

func TestCompatibilityBatchRollback(t *testing.T) {
	db := compatDB(t, "mem://")
	if _, err := db.Exec("CREATE TABLE entries (id INT); CREATE INDEX broken ON entries(absent)"); err == nil {
		t.Fatal("invalid batch succeeded")
	}
	changed(t, db, 0, "CREATE TABLE entries (id INT)")
}

func TestCompatibilityPartialRecovery(t *testing.T) {
	for _, mode := range []string{"disk", "wal", "advancedwal"} {
		t.Run(mode, func(t *testing.T) {
			dsn := "file:" + filepath.Join(t.TempDir(), "proof") + "?mode=" + mode
			db := compatDB(t, dsn)
			changed(t, db, 0, `CREATE TABLE proof (tenant TEXT, ticket TEXT, stamp DATETIME DEFAULT CURRENT_TIMESTAMP, UNIQUE(tenant,ticket));
 CREATE UNIQUE INDEX uq_ticket ON proof(ticket DESC) WHERE ticket!='';`)
			changed(t, db, 2, "INSERT INTO proof(tenant,ticket) VALUES ('a',''),('b','')")
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec("INSERT INTO proof(tenant,ticket) VALUES ('c','t')"); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = compatDB(t, dsn)
			changed(t, db, 0, "INSERT OR IGNORE INTO proof(tenant,ticket) VALUES ('d','t')")
			changed(t, db, 1, "INSERT OR IGNORE INTO proof(tenant,ticket) VALUES ('d','')")
			var n int
			if err := db.QueryRow("SELECT COUNT(*) FROM proof WHERE ticket=''").Scan(&n); err != nil || n != 3 {
				t.Fatalf("outside filter %d %v", n, err)
			}
			var stamp time.Time
			if err := db.QueryRow("SELECT stamp FROM proof WHERE ticket='t'").Scan(&stamp); err != nil || stamp.IsZero() {
				t.Fatalf("stamp %v %v", stamp, err)
			}
			var ddl string
			if err := db.QueryRow("SELECT sql FROM sqlite_master WHERE type='index' AND name='uq_ticket'").Scan(&ddl); err != nil || !strings.Contains(ddl, " DESC) WHERE ") {
				t.Fatalf("index ddl %q: %v", ddl, err)
			}
		})
	}
}

func TestCompatibilityClockAndCounts(t *testing.T) {
	db := compatDB(t, "mem://")
	changed(t, db, 0, "CREATE TABLE records (k TEXT, v TEXT, stamp DATETIME DEFAULT CURRENT_TIMESTAMP, UNIQUE(k,v))")
	ts := time.Date(2026, 12, 31, 23, 59, 59, 200, time.UTC)
	changed(t, db, 1, "INSERT INTO records VALUES (?,?,?)", "a", "one", ts)
	var got time.Time
	if err := db.QueryRow("SELECT stamp FROM records").Scan(&got); err != nil || !got.Equal(ts) {
		t.Fatalf("stamp %v %v", got, err)
	}
	changed(t, db, 1, "INSERT INTO records(k,v) VALUES ('a','one'),('b','two') ON CONFLICT(k,v) DO NOTHING")
	changed(t, db, 0, "INSERT INTO records(k,v) VALUES ('a','one') ON CONFLICT(k,v) DO UPDATE SET v='x' WHERE 1=0")
	changed(t, db, 0, "INSERT INTO records SELECT * FROM records ON CONFLICT DO NOTHING")
	changed(t, db, 0, "CREATE TABLE copies(k TEXT,v TEXT)")
	changed(t, db, 2, "INSERT INTO copies SELECT k,v FROM records")
	var cid, nn, pk int
	var name, kind string
	var def sql.NullString
	rows, err := db.Query("PRAGMA table_info(records)")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := rows.Scan(&cid, &name, &kind, &nn, &def, &pk); err != nil {
			t.Fatal(err)
		}
	}
	if err := rows.Err(); err != nil || name != "stamp" || def.String != "CURRENT_TIMESTAMP" {
		t.Fatalf("default %q %v", def.String, err)
	}
}

func TestCompatibilityMembershipOrder(t *testing.T) {
	db := compatDB(t, "mem://")
	changed(t, db, 0, "CREATE TABLE members(team INT, name TEXT); CREATE TABLE teams(id INT PRIMARY KEY)")
	changed(t, db, 1, "INSERT INTO teams VALUES (1)")
	changed(t, db, 3, "INSERT INTO members VALUES (1,'Z'),(1,'alex'),(1,'Ä')")
	for _, stmt := range []string{"SELECT name FROM members ORDER BY name COLLATE NOCASE LIMIT 1", "SELECT m.name FROM members m INNER JOIN teams t ON t.id=m.team ORDER BY m.name COLLATE NOCASE, m.team LIMIT 1"} {
		var got string
		if err := db.QueryRow(stmt).Scan(&got); err != nil || got != "alex" {
			t.Errorf("%s: %q %v", stmt, got, err)
		}
	}
}

func TestCompatibilityStandaloneWALIndex(t *testing.T) {
	dsn := "file:" + filepath.Join(t.TempDir(), "events") + "?mode=wal"
	db := compatDB(t, dsn)
	changed(t, db, 0, "CREATE TABLE events (token TEXT)")
	changed(t, db, 0, "CREATE UNIQUE INDEX tokens ON events(token) WHERE token IS NOT NULL")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = compatDB(t, dsn)
	changed(t, db, 0, "CREATE UNIQUE INDEX IF NOT EXISTS tokens ON events(token) WHERE token IS NOT NULL")
	changed(t, db, 1, "INSERT INTO events VALUES ('x')")
	changed(t, db, 0, "INSERT OR IGNORE INTO events VALUES ('x')")
	changed(t, db, 0, "DROP INDEX tokens")
	changed(t, db, 1, "INSERT INTO events VALUES ('x')")
}

func TestCompatibilityDiskCreateIsolation(t *testing.T) {
	db := compatDB(t, "file:"+filepath.Join(t.TempDir(), "db")+"?mode=disk")
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("CREATE TABLE staging (k TEXT)"); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM staging").Scan(&count); err == nil {
		t.Fatal("uncommitted CREATE visible to a second connection")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	changed(t, db, 0, "CREATE TABLE staging (k TEXT)")
}

func TestCompatibilityFailedInsertRollback(t *testing.T) {
	db := compatDB(t, "mem://")
	changed(t, db, 0, "CREATE TABLE refs (id INT PRIMARY KEY); CREATE TABLE logs (id INT, parent INT REFERENCES refs(id), token TEXT); CREATE UNIQUE INDEX uq_token ON logs(token) WHERE token!=''")
	changed(t, db, 1, "INSERT INTO refs VALUES(1)")
	if _, err := db.Exec("INSERT OR IGNORE INTO logs VALUES (1,1,'abc'),(2,2,'other')"); err == nil {
		t.Fatal("ignored foreign key violation")
	}
	changed(t, db, 1, "INSERT OR IGNORE INTO logs VALUES(1,1,'abc')")
	changed(t, db, 1, "INSERT OR IGNORE INTO logs VALUES(2,1,'')")
	changed(t, db, 2, "UPDATE logs SET token=''")
	changed(t, db, 1, "INSERT OR IGNORE INTO logs VALUES(3,1,'abc')")
}
