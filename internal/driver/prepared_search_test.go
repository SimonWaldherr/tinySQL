package driver

import (
	"database/sql"
	"testing"
)

func TestPreparedSearchRebinding(t *testing.T) {
	db, err := sql.Open("tinysql", "mem://?tenant=search")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{"CREATE TABLE items (id INT, label TEXT)", "INSERT INTO items VALUES (1,'alpha'),(2,'Beta'),(3,'a_b'),(4,'é'),(5,NULL)"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	type run struct {
		args []any
		want int
	}
	for _, tc := range []struct {
		where string
		cases []run
	}{
		{"label ILIKE ? OR label ILIKE ? OR label ILIKE ?", []run{
			{[]any{"%ph%", "%al%", "%É%"}, 2},
			{[]any{"%et%", "%eta%", "%z%"}, 1},
			{[]any{nil, "%a_b%", "%z%"}, 1},
			{[]any{"%b%", "%z%", "%É%"}, 3},
		}},
		{"LOWER(label) LIKE ?", []run{
			{[]any{"%be%"}, 1},
			{[]any{"%BE%"}, 0},
			{[]any{"%é%"}, 1},
			{[]any{nil}, 0},
		}},
		{"label ILIKE ? AND id IN (?, ?, ?, ?, ?) AND id BETWEEN 1 AND ?", []run{
			{[]any{"a%", 1, 2, 3, 4, 5, 3}, 2},
			{[]any{"b%", nil, 2, 4, 1, 1, 1}, 0},
			{[]any{"b%", nil, 2, 4, 1, 1, 2}, 1},
			{[]any{nil, 1, 2, 3, 4, 5, 4}, 0},
			{[]any{"_", 1, 2, 3, 4, 5, 4.5}, 1},
		}},
		{"label NOT LIKE ? AND label NOT IN (?, ?) AND id NOT BETWEEN ? AND 3", []run{
			{[]any{"a%", "Beta", nil, 3}, 0},
			{[]any{"a%", "Beta", "other", nil}, 1},
			{[]any{`a\_%`, "é", "other", 3}, 2},
			{[]any{"%", "Beta", "é", 2}, 0},
		}},
	} {
		stmt, err := db.Prepare("SELECT COUNT(*) FROM items WHERE " + tc.where)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range tc.cases {
			var got int
			if err := stmt.QueryRow(c.args...).Scan(&got); err != nil || got != c.want {
				t.Fatalf("%s %v: got %d,%v want %d", tc.where, c.args, got, err, c.want)
			}
		}
		stmt.Close()
	}
}
