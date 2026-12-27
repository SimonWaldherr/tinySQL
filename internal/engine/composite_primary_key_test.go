package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestCompositePrimaryKey(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	exec := func(sql string) *ResultSet { return executeIndexSQL(t, db, sql) }
	exec("CREATE TABLE tiles (x INT, y INT, z INT, payload TEXT, CONSTRAINT coords PRIMARY KEY (Z, x, y))")
	exec("INSERT INTO tiles VALUES (1, 2, 3, 'a'), (1, 2, 4, 'b'), (1, 3, 3, 'c')")
	for _, query := range []string{
		"INSERT INTO tiles VALUES (1, 2, 3, 'duplicate')",
		"INSERT INTO tiles VALUES (NULL, 2, 3, 'missing')",
		"INSERT INTO tiles (x, y) VALUES (9, 9)",
		"UPDATE tiles SET y = NULL WHERE z = 4",
		"ALTER TABLE tiles ADD COLUMN duplicate_id INT PRIMARY KEY",
		"UPDATE tiles SET z = 3 WHERE z = 4",
		"INSERT INTO tiles VALUES (1, 2, 4, 'd') ON CONFLICT(z,x,y) DO UPDATE SET z = 3",
	} {
		if _, err := Execute(t.Context(), db, "default", mustParse(query)); err == nil {
			t.Fatalf("accepted %s", query)
		}
	}
	exec("INSERT INTO tiles VALUES (1, 2, 3, 'd') ON CONFLICT(z,x,y) DO UPDATE SET payload = excluded.payload")
	exec("UPDATE tiles SET z = 5 WHERE z = 4")
	exec("INSERT INTO tiles VALUES (1, 2, 4, 'e')")
	exec("DELETE FROM tiles WHERE z = 5")
	exec("INSERT INTO tiles VALUES (1, 2, 5, 'f')")
	rows := exec("SELECT payload FROM tiles ORDER BY payload").Rows
	if len(rows) != 4 || rows[0]["payload"] != "c" || rows[1]["payload"] != "d" || rows[2]["payload"] != "e" || rows[3]["payload"] != "f" {
		t.Fatal(rows)
	}
	plan := exec("EXPLAIN SELECT payload FROM tiles WHERE x=1 AND z=3 AND y=2")
	if detail := fmt.Sprint(plan.Rows); !strings.Contains(detail, "INDEX POINT SEEK") || !strings.Contains(detail, "index=PRIMARY") {
		t.Fatal(plan.Rows)
	}
	exec("ALTER TABLE tiles RENAME COLUMN z TO zoom")
	for _, pragma := range []string{"table_info", "table_xinfo"} {
		info := exec("PRAGMA " + pragma + "(tiles)").Rows
		for i, ordinal := range []int{2, 3, 1, 0} {
			if info[i]["pk"] != ordinal || info[i]["notnull"] != sqliteBoolInt(ordinal > 0) {
				t.Fatal(info)
			}
		}
	}
	constraints := exec("SELECT column_name FROM sys.constraints WHERE table_name='tiles' AND constraint_type='PRIMARY KEY'").Rows
	if len(constraints) != 3 {
		t.Fatal(constraints)
	}
	ddl := exec("SELECT sql FROM sqlite_master WHERE name='tiles'").Rows[0]["sql"].(string)
	if !strings.Contains(ddl, `PRIMARY KEY ("zoom", "x", "y")`) {
		t.Fatal(ddl)
	}
	exec("DROP TABLE tiles")
	exec(ddl)
	exec("INSERT INTO tiles VALUES (1, 2, 3, 'new') ON CONFLICT(zoom,x,y) DO NOTHING")
}

func TestCompositePrimaryKeyStorage(t *testing.T) {
	for _, mode := range append(cpuBenchmarkModes, storage.ModeWAL, storage.ModeAdvancedWAL) {
		t.Run(mode.String(), func(t *testing.T) {
			db, cfg := cpuModeFixture(t, mode)
			executeIndexSQL(t, db, "CREATE TABLE embeddings (model TEXT, dims INT, revision INT, PRIMARY KEY (model, dims))")
			executeIndexSQL(t, db, "INSERT INTO embeddings VALUES ('small', 64, 1), ('small', 128, 1)")
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := storage.OpenDB(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if _, err := Execute(t.Context(), reopened, "default", mustParse("INSERT INTO embeddings VALUES ('small', 64, 2)")); err == nil {
				t.Fatal("duplicate key accepted after reopen")
			}
			executeIndexSQL(t, reopened, "INSERT INTO embeddings VALUES ('small', 64, 2) ON CONFLICT(model,dims) DO UPDATE SET revision=excluded.revision")
			rows := executeIndexSQL(t, reopened, "SELECT revision FROM embeddings WHERE model='small' AND dims=64").Rows
			if len(rows) != 1 || fmt.Sprint(rows[0]["revision"]) != "2" {
				t.Fatal(rows)
			}
		})
	}
}
