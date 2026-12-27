package driver

import (
	"bytes"
	"database/sql"
	"testing"
)

// Copy the content table alone. Search indexes must be reproducible without
// SQLite shadow tables or trigger bodies, even after reopening the target.
func TestSQLiteRetrievalMigration(t *testing.T) {
	_, src := sqliteDiffOpenPair(t)
	dsn := advancedWALDSN(t, "features")
	open := func() *sql.DB {
		db, err := sql.Open("tinysql", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	dst := open()
	const schema = `CREATE TABLE features (
		source TEXT NOT NULL, feature_id INTEGER NOT NULL,
		label TEXT, geom TEXT, embedding BLOB,
		PRIMARY KEY (source,feature_id))`
	for _, db := range []*sql.DB{src, dst} {
		if _, err := db.Exec(schema); err != nil {
			t.Fatal(err)
		}
	}
	const id int64 = 1<<53 + 1
	vec := []byte{0, 0, 128, 63, 0, 0, 0, 0}
	const insert = "INSERT INTO features VALUES (?, ?, ?, ?, ?)"
	for i := range 160 {
		geom := `{"type":"Point","coordinates":[10,20]}`
		if i == 1 {
			geom = `{"type":"Point","coordinates":[4,5]}`
		}
		if _, err := src.Exec(insert, "survey", id-1+int64(i), "Café am Park", geom, vec); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := src.Query("SELECT source,feature_id,label,geom,embedding FROM features ORDER BY feature_id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	tx, err := dst.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare(insert)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for rows.Next() {
		var source, label, geom string
		var key int64
		var data []byte
		if err := rows.Scan(&source, &key, &label, &geom, &data); err != nil {
			t.Fatal(err)
		}
		if _, err := stmt.Exec(source, key, label, geom, data); err != nil {
			t.Fatal(err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	const scope = `{"pre_filter":{"equals":{"source":"survey"},"spatial":{"geometry_column":"geom","bbox":[3,4,5,6]}}}`
	for round := range 2 {
		var n int
		if err := dst.QueryRow("SELECT COUNT(*) FROM features").Scan(&n); err != nil || n != 160 {
			t.Fatalf("rows %d: %v", n, err)
		}
		for _, q := range []struct {
			sql string
			arg any
		}{
			{"SELECT feature_id,embedding FROM FTS5_SEARCH_FILTERED('features', ?, 1, ?, 'label')", `("cafe"* OR bistro*) AND park`},
			{"SELECT feature_id,embedding FROM VEC_SEARCH_FILTERED('features','embedding', ?, 1, ?)", vec},
		} {
			var got int64
			var data []byte
			if err := dst.QueryRow(q.sql, q.arg, scope).Scan(&got, &data); err != nil || got != id || !bytes.Equal(data, vec) {
				t.Fatalf("round %d %s: id %d, bytes %x, err %v", round, q.sql, got, data, err)
			}
		}
		if round == 0 {
			if err := dst.Close(); err != nil {
				t.Fatal(err)
			}
			dst = open()
		}
	}
}
