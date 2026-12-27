package driver

import (
	"database/sql"
	"testing"
)

func TestSQLPreparedUpsertChain(t *testing.T) {
	db, err := sql.Open("tinysql", "mem://?tenant=default")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE features (id INT PRIMARY KEY, code TEXT UNIQUE, label TEXT)"); err != nil {
		t.Fatal(err)
	}
	stmt, err := db.Prepare(`INSERT INTO features (id,code,label) VALUES (?,?,?)
		ON CONFLICT (id) DO UPDATE SET label = ? WHERE ? > 0
		ON CONFLICT (code) DO UPDATE SET label = excluded.label || ?
		RETURNING id,label`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for _, tc := range []struct {
		id                 int
		code, label, first string
		enabled            int
		suffix             string
		want               string
	}{
		{1, "a", "seed", "unused", 1, "!", "seed"},
		{2, "a", "second", "unused", 1, "!", "second!"},
		{1, "a", "unused", "first", 1, "?", "first"},
		{1, "a", "must skip", "unused", 0, "?", ""},
		{2, "a", "again", "unused", 0, "?", "again?"},
		{1, "b", "unused", "rebound", 1, "-", "rebound"},
	} {
		var id int
		var label string
		err := stmt.QueryRow(tc.id, tc.code, tc.label, tc.first, tc.enabled, tc.suffix).Scan(&id, &label)
		if tc.want == "" && err == sql.ErrNoRows {
			continue
		}
		if err != nil || id != 1 || label != tc.want {
			t.Fatalf("%+v: got %d %q, %v", tc, id, label, err)
		}
	}
}
