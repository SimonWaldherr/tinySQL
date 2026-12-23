package engine

import (
	"context"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Every row of a virtual table must carry its own values under the qualified
// names, whether the alias is explicit or defaulted to the table name.
func TestVirtualTableQualifiedColumns(t *testing.T) {
	db := storage.NewDB()
	run := func(sql string) *ResultSet {
		t.Helper()
		stmt, err := NewParser(sql).ParseStatement()
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		rs, err := Execute(context.Background(), db, "default", stmt)
		if err != nil {
			t.Fatalf("execute %q: %v", sql, err)
		}
		return rs
	}
	run("CREATE TABLE a (id INT)")
	run("CREATE TABLE b (id INT)")

	for _, sql := range []string{
		"SELECT f.name AS n, name AS plain FROM sys.functions f",
		"SELECT sys.functions.name AS n, name AS plain FROM sys.functions",
		"SELECT m.name AS n, name AS plain FROM sqlite_master m",
	} {
		rs := run(sql)
		if len(rs.Rows) < 2 {
			t.Fatalf("%q returned %d rows", sql, len(rs.Rows))
		}
		for _, row := range rs.Rows {
			if row["n"] == nil || row["n"] != row["plain"] {
				t.Fatalf("%q: qualified %v != unqualified %v", sql, row["n"], row["plain"])
			}
		}
	}
}
