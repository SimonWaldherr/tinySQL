package driver

import "testing"

func TestSQLPreparedLengthFilter(t *testing.T) {
	db := orderByFixture(t)
	if _, err := db.Exec("INSERT INTO t VALUES (4, 'é🙂', 0, 0), (5, NULL, 0, 0)"); err != nil {
		t.Fatal(err)
	}
	stmt, err := db.Prepare("SELECT COUNT(*) FROM t WHERE ? < LENGTH(name)")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for _, tc := range []struct {
		bound any
		want  int
	}{{nil, 0}, {1, 1}, {2, 0}, {1.5, 1}, {nil, 0}, {0, 4}} {
		var got int
		if err := stmt.QueryRow(tc.bound).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != tc.want {
			t.Fatalf("bound %v: got %d, want %d", tc.bound, got, tc.want)
		}
	}
}
