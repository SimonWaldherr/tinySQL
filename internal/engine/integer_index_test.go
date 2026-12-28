package engine

import (
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestIntegerIndexWindowMatchesScan(t *testing.T) {
	indexed := integerIndexFixture(t, 4000, true)
	scanned := integerIndexFixture(t, 4000, false)
	check := func(sql string) {
		t.Helper()
		got, want := rangeExec(t, indexed, sql), rangeExec(t, scanned, sql)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v, want %v", sql, got, want)
		}
		cols, err := ExecuteColumnar(t.Context(), indexed, "default", mustParse(sql))
		if err != nil || !reflect.DeepEqual(*cols, columnarFromRows(want)) {
			t.Fatalf("%s: columns %v, %v; want %v", sql, cols, err, want)
		}
	}
	for _, predicate := range []string{
		"tenant='beta'", "'alpha'=tenant AND tick BETWEEN 10 AND 90",
		"tick>=50 AND tick>60 AND tenant='delta' AND 100>tick",
		"tenant='gamma' AND tick BETWEEN 30 AND 10", "tenant='absent' AND tick<90",
		"tenant='beta' AND tick>9223372036854775807",
		"tenant='alpha' AND tick>=10 AND id%3=0",
		"id>=50 AND tenant='alpha' AND (tick<20 OR id<500) AND tick>=10 AND id<800",
		"id>50 AND tick>60 AND tenant='beta' AND tick<75 AND id IN (52,53,54)",
		"tenant='alpha' AND tenant='beta' AND tick<50",
	} {
		from := " FROM events WHERE " + predicate
		check("SELECT id, tick AS stamp" + from + " ORDER BY stamp DESC LIMIT 17 OFFSET 13")
		check("SELECT id" + from + " ORDER BY tick LIMIT 5 OFFSET 198")
		check("SELECT MAX(tick) AS hi, MIN(tick) AS lo" + from)
		check("SELECT COUNT(*) AS n, COUNT(tick) AS c, COUNT(NULL) AS missing, COUNT(1) AS one, MIN(tick) AS lo, MAX(tick) AS hi" + from)
	}
	const from = " FROM events WHERE tenant='beta' AND tick>=10"
	check("SELECT COUNT(*) AS n" + from + " HAVING COUNT(*) > 0 LIMIT 1")
	check("SELECT COUNT(*) AS n" + from + " LIMIT 1 OFFSET 1")
	check("SELECT COUNT(*) FILTER (WHERE id>1000) AS n" + from)
	check("SELECT COUNT(DISTINCT tick) AS n" + from)
	check("SELECT DISTINCT tick" + from + " ORDER BY tick DESC LIMIT 3 OFFSET 1")
	check("SELECT id" + from + " ORDER BY tick DESC, id DESC LIMIT 5")
	for _, tc := range []struct{ query, access string }{
		{"SELECT id" + from + " ORDER BY tick DESC LIMIT 2", "INDEX RANGE PAGE"},
		{"SELECT COUNT(*)" + from, "INDEX RANGE AGGREGATE"},
	} {
		explain := rangeExec(t, indexed, "EXPLAIN "+tc.query)
		if !strings.Contains(fmt.Sprint(explain.Rows), tc.access) {
			t.Errorf("%s: %v", tc.query, explain.Rows)
		}
	}
}

func TestIntegerIndexWindowRebindAndMutate(t *testing.T) {
	indexed, scanned := integerIndexFixture(t, 400, true), integerIndexFixture(t, 400, false)
	for _, sql := range []string{
		"SELECT id,tick FROM events WHERE tenant='alpha' AND tick>=1 ORDER BY tick DESC LIMIT 4 OFFSET 1",
		"SELECT id,tick FROM events WHERE tenant='alpha' AND id>=1 ORDER BY tick DESC LIMIT 4 OFFSET 1",
		"SELECT MIN(tick) AS lo, MAX(tick) AS hi, COUNT(*) AS n FROM events WHERE tenant='alpha' AND tick>=1",
	} {
		stmt := mustParse(sql).(*Select)
		pred := stmt.Where.(*Binary)
		name := pred.Left.(*Binary).Right.(*Literal)
		low := pred.Right.(*Binary).Right.(*Literal)
		name.Parameter, low.Parameter = true, true
		for i, value := range []any{1, int64(11), int64(math.MinInt64), int64(math.MaxInt64), nil, 5.5, 2} {
			name.BindValue([]string{"alpha", "beta"}[i%2], false)
			low.BindValue(value, false)
			got, err := Execute(t.Context(), indexed, "default", stmt)
			want, wantErr := Execute(t.Context(), scanned, "default", stmt)
			if err != nil || wantErr != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("%s, bound %v: got %v, %v, want %v, %v", sql, value, got, err, want, wantErr)
			}
			if i == 0 {
				for _, db := range []*storage.DB{indexed, scanned} {
					rangeExec(t, db, "INSERT INTO events VALUES ('beta', 75, 1200)")
					rangeExec(t, db, "UPDATE events SET tick=102 WHERE id=13")
					rangeExec(t, db, "DELETE FROM events WHERE id=9")
				}
			}
		}
	}
}

func TestIntegerIndexWindowNullsAndTypes(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	table := storage.NewTable("readings", []storage.Column{{Name: "seq", Type: storage.Int64Type}}, false)
	table.Rows = [][]any{{nil}, {int64(math.MaxInt64)}, {int64(1)}, {1}, {int64(math.MinInt64)}}
	if err := table.CreateSecondaryIndex("timeline", []string{"seq"}, false); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		q    string
		want []Row
	}{
		{"SELECT MIN(seq) AS lo,MAX(seq) AS hi,COUNT(seq) AS n FROM readings", []Row{{"lo": int64(math.MinInt64), "hi": int64(math.MaxInt64), "n": 4}}},
		{"SELECT MIN(seq) AS lo,MAX(seq) AS hi FROM readings WHERE seq BETWEEN 1 AND 1", []Row{{"lo": int64(1), "hi": int64(1)}}},
		{"SELECT COUNT(*) AS n, COUNT(seq) AS c FROM readings", []Row{{"n": 5, "c": 4}}},
		{"SELECT seq FROM readings ORDER BY seq DESC NULLS FIRST LIMIT 2", []Row{{"seq": nil}, {"seq": int64(math.MaxInt64)}}},
		{"SELECT seq FROM readings WHERE seq < 2 ORDER BY seq DESC LIMIT 2", []Row{{"seq": int64(1)}, {"seq": 1}}},
	} {
		got := rangeExec(t, db, tc.q)
		if !reflect.DeepEqual(got.Rows, tc.want) {
			t.Fatalf("%s: got %#v, want %#v", tc.q, got.Rows, tc.want)
		}
	}
}

func TestIntegerIndexAppendProfile(t *testing.T) {
	table := storage.NewTable("append_profile", []storage.Column{{Name: "key", Type: storage.Int64Type}}, false)
	table.Rows = [][]any{{int64(1)}}
	initial := numericColumnProfileFor(table)
	for _, value := range []any{nil, 2, "text", 3.5, []byte{0}} {
		table.Rows = append(table.Rows, []any{value})
		table.MarkDirtyFrom(len(table.Rows) - 1)
		table.Version++
		profile := numericColumnProfileFor(table)
		want := make([]indexColumnKinds, len(table.Cols))
		profileIndexRows(want, table.Rows)
		if !reflect.DeepEqual(profile.kinds, want) || initial.kinds[0] != indexInteger {
			t.Fatalf("appended %v: got %v, want %v, initial %v", value, profile.kinds, want, initial.kinds)
		}
	}
	table.Rows = [][]any{{int64(7)}}
	table.MarkDirtyFrom(-1)
	table.Version++
	if !numericColumnIsIntegerOrNull(table, 0) {
		t.Fatal("removed values still present in profile")
	}
}

func TestIntegerIndexTimeseries(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	rangeExec(t, db, "CREATE VIRTUAL TABLE metrics USING timeseries")
	rangeExec(t, db, "INSERT INTO metrics VALUES ('cpu',1000,0.25), ('cpu',1010,0.75), ('other',1030,1.0), ('cpu',1010,0.5)")
	latest := mustParse("SELECT time,value FROM metrics WHERE series='cpu' ORDER BY time DESC LIMIT 2")
	for i, want := range [][]Row{
		{{"time": 1010, "value": 0.75}, {"time": 1010, "value": 0.5}},
		{{"time": 1020, "value": 0.125}, {"time": 1010, "value": 0.75}},
	} {
		got, err := Execute(t.Context(), db, "default", latest)
		if err != nil || !reflect.DeepEqual(got.Rows, want) {
			t.Fatalf("latest: %v, %v; want %v", got, err, want)
		}
		if i == 0 {
			rangeExec(t, db, "INSERT INTO metrics VALUES ('cpu',1020,0.125)")
		}
	}
	const query = "SELECT COUNT(*) AS n,MIN(time) AS first_tick,MAX(time) AS last_tick FROM metrics WHERE series='cpu' AND time BETWEEN 1000 AND 1010"
	got := rangeExec(t, db, query)
	if !reflect.DeepEqual(got.Rows, []Row{{"n": 3, "first_tick": 1000, "last_tick": 1010}}) {
		t.Fatal(got.Rows)
	}
	explain := rangeExec(t, db, "EXPLAIN "+query)
	if !strings.Contains(fmt.Sprint(explain.Rows), "INDEX RANGE AGGREGATE") {
		t.Fatal(explain.Rows)
	}
}
