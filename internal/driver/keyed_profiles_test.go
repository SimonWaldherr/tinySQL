package driver

import (
	"database/sql"
	"errors"
	"testing"
)

func TestPreparedDocumentReplaceAndRead(t *testing.T) {
	db, err := OpenInMemory("default")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("CREATE VIRTUAL TABLE docs USING document"); err != nil {
		t.Fatal(err)
	}
	put, err := db.Prepare("INSERT INTO docs VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET document=excluded.document")
	if err != nil {
		t.Fatal(err)
	}
	defer put.Close()
	field, err := db.Prepare("SELECT JSON_GET(document, ?) AS field FROM docs WHERE id = ?")
	if err != nil {
		t.Fatal(err)
	}
	defer field.Close()
	check := func(path any, want any) {
		t.Helper()
		var value any
		if err := field.QueryRow(path, "a").Scan(&value); err != nil || value != want {
			t.Fatalf("path %v: got %v / %v, want %v", path, value, err, want)
		}
	}
	if _, err := put.Exec("a", `{"name":"Ada","meta":[1]}`); err != nil {
		t.Fatal(err)
	}
	check("name", "Ada")
	check("meta[0]", float64(1))
	check(nil, nil)
	check("missing", nil)
	buf := []byte(`{"name":"Lin","meta":[false]}`)
	if _, err := put.Exec("a", buf); err != nil {
		t.Fatal(err)
	}
	clear(buf)
	check("name", "Lin")
	check("meta[0]", false)
	if _, err := put.Exec("a", `{"name":1} trailing`); err == nil {
		t.Fatal("invalid replacement accepted")
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Stmt(put).Exec("a", `{"name":"temporary"}`); err != nil {
		t.Fatal(err)
	}
	var value string
	if err := tx.Stmt(field).QueryRow("name", "a").Scan(&value); err != nil || value != "temporary" {
		t.Fatalf("transaction read: %s, %v", value, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	check("name", "Lin")
	if err := field.QueryRow("name", "absent").Scan(&value); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("missing key: %v", err)
	}
}
