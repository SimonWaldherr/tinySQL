package engine

import (
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestFilteredJoinSQLite(t *testing.T) {
	const n = 4000
	db, sqlite := filteredJoinFixture(t, n)
	env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
	for _, tc := range filteredJoinQueries(n) {
		t.Run(tc.name, func(t *testing.T) {
			ref, err := sqlite.Prepare(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer ref.Close()
			want, err := sqliteFilteredRows(ref)
			if err != nil || len(want) == 0 {
				t.Fatalf("SQLite rows %v, error %v", want, err)
			}
			stmt := mustParse(tc.sql).(*Select)
			got, profile, err := ExecuteWithProfile(t.Context(), db, "default", stmt)
			if err != nil || !reflect.DeepEqual(got.Rows, want) {
				t.Fatalf("got %v, error %v, want %v", got, err, want)
			}
			cols, err := ExecuteColumnar(t.Context(), db, "default", stmt)
			if err != nil || !reflect.DeepEqual(*cols, columnarFromRows(got)) {
				t.Fatalf("columnar result %v, error %v", cols, err)
			}
			if tc.name == "filter" {
				plan, used, err := buildSimpleSelectPlan(env, stmt)
				if err != nil || !used || !plan.orderedIndexPage || !plan.residualFilter || len(plan.rowIDs) != 20 {
					t.Fatalf("expected filtered index page, got %+v, error %v", plan, err)
				}
				return
			}
			stages := checkExecutionProfile(t, profile, int64(len(want)))
			operation := map[string]string{"join": "JOIN INDEX PAGE", "rank": "JOIN PROBE/TOP-N", "group": "JOIN PROBE/FILTER/AGGREGATE"}[tc.name]
			if stage := stages[operation]; stage.Calls != 1 || tc.name == "join" && stage.Rows != 27 {
				t.Fatalf("unexpected %s stage: %+v", operation, stage)
			}
		})
	}
}

func TestFilteredJoinPageMatchesGeneric(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, "CREATE TABLE events (id INT, tick INT, device INT, tag TEXT)")
	execSQL(t, db, "CREATE TABLE devices (id INT, zone TEXT)")
	execSQL(t, db, "INSERT INTO devices VALUES(1,'east'),(1,'west'),(2,'other'),(NULL,'east'),(4,'east'),(1,'extra')")
	left, err := db.Get("default", "events")
	if err != nil {
		t.Fatal(err)
	}
	for i := range hashJoinThreshold + 53 {
		left.Rows = append(left.Rows, []any{i, i * 7 % 13, []any{1, 2, 3, 4, nil}[i%5], []any{"rail", "road", nil}[i%3]})
	}
	left.Version++
	execSQL(t, db, "CREATE INDEX times ON events(tick)")
	env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
	const from = "SELECT e.id AS id,e.tick AS stamp,d.zone AS name FROM events e JOIN devices d ON e.device=d.id WHERE "
	const sql = from + "(e.tag LIKE 'ra%' OR e.tag IS NULL) AND e.tick BETWEEN 2 AND 11 AND d.zone IN ('east','west') ORDER BY "
	for _, tail := range []string{"stamp DESC LIMIT 17 OFFSET 5", "stamp LIMIT 4 OFFSET 1", "stamp LIMIT 9 OFFSET 9999", "name,stamp DESC LIMIT 15 OFFSET 9"} {
		query := sql + tail
		stmt := mustParse(query).(*Select)
		actual, used, err := executeSimpleJoinFastPath(env, stmt, nil)
		if err != nil || !used {
			t.Fatalf("%s: handled %t, error %v", query, used, err)
		}
		generic := execSQL(t, db, strings.Replace(query, "WHERE ", "WHERE 1=1 AND ", 1))
		if !reflect.DeepEqual(actual, generic) {
			t.Fatalf("%s: got %v, want %v", query, actual, generic)
		}
	}
	for _, where := range []string{"e.device=d.id", "e.tick+1>5", "e.tag LIKE 'r%' OR d.zone='east'", "e.tick='abc'", "1=1"} {
		stmt := mustParse(from + where + " ORDER BY stamp LIMIT 3").(*Select)
		if _, used, err := executeSimpleJoinFastPath(env, stmt, nil); used || err != nil {
			t.Fatalf("expected fallback for %s, handled %t, error %v", where, used, err)
		}
	}

	const page = from + "e.tick>=3 AND d.zone='east' ORDER BY stamp LIMIT 9 OFFSET 1"
	stmt := mustParse(page).(*Select)
	check := func(sql string) {
		t.Helper()
		actual, err := Execute(t.Context(), db, "default", stmt)
		want := execSQL(t, db, strings.Replace(sql, "WHERE ", "WHERE 1=1 AND ", 1))
		if err != nil || !reflect.DeepEqual(actual, want) {
			t.Fatalf("%s: got %v, error %v, want %v", sql, actual, err, want)
		}
	}
	check(page)
	execSQL(t, db, "UPDATE devices SET zone='east' WHERE id=2")
	execSQL(t, db, "INSERT INTO events VALUES(9900,3,2,'rail')")
	check(page)
	stmt = mustParse(page).(*Select)
	zone := stmt.Where.(*Binary).Right.(*Binary).Right.(*Literal)
	zone.Parameter = true
	for _, value := range []string{"west", "extra", "absent", "east"} {
		zone.BindValue(value, false)
		check(strings.Replace(page, "east", value, 1))
	}
}
