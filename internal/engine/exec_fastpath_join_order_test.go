package engine

import (
	"context"
	"errors"
	"math"
	"math/big"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRankedJoinPageMatchesGeneric(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	left := storage.NewTable("events", []storage.Column{
		{Name: "bucket", Type: storage.IntType}, {Name: "event_id", Type: storage.IntType}, {Name: "score", Type: storage.Float64Type},
	}, false)
	right := storage.NewTable("labels", []storage.Column{
		{Name: "bucket", Type: storage.IntType}, {Name: "label", Type: storage.TextType},
	}, false)
	for i := range hashJoinThreshold + 31 {
		var score any = i * 13 % 15
		if i%7 == 0 {
			score = nil
		} else if i%11 == 0 {
			score = big.NewRat(int64(i%13), 7)
		}
		left.Rows = append(left.Rows, []any{i % 5, i, score})
	}
	left.Rows = append(left.Rows, []any{int64(1), 10001, 0}, []any{nil, 10002, nil})
	right.Rows = [][]any{{1, "b"}, {2, "f"}, {1, "a"}, {0, "c"}, {3, nil}, {3, "d"}, {int64(1), "e"}, {nil, "n"}}
	for _, table := range []*storage.Table{left, right} {
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
	}
	env := ExecEnv{ctx: t.Context(), tenant: "default", db: db}
	const query = `SELECT e.event_id AS id, r.label AS label, e.score AS score
		FROM events AS e JOIN labels AS r ON r.bucket = e.bucket ORDER BY `
	for _, tail := range []string{
		"score DESC NULLS FIRST, label NULLS LAST LIMIT 20 OFFSET 7",
		"label NULLS LAST, score DESC NULLS LAST LIMIT 23 OFFSET 201",
		"score NULLS FIRST LIMIT 20 OFFSET 7",
		"score DESC NULLS LAST LIMIT 20 OFFSET 7",
		"id DESC, label NULLS FIRST LIMIT 20 OFFSET 7",
		"score NULLS FIRST LIMIT 10000",
		"label LIMIT 10 OFFSET 10000",
	} {
		t.Run(tail, func(t *testing.T) {
			sql := query + tail
			page, used, err := executeSimpleJoinFastPath(env, mustParse(sql).(*Select), nil)
			if err != nil || !used {
				t.Fatalf("ranked join page handled=%t, err=%v", used, err)
			}
			generic := execSQL(t, db, strings.Replace(sql, "ORDER BY", "WHERE 1=1 ORDER BY", 1))
			if !reflect.DeepEqual(page, generic) {
				t.Fatalf("ranked result count %d, want %d with identical rows and columns", len(page.Rows), len(generic.Rows))
			}
			if actual := execSQL(t, db, sql); !reflect.DeepEqual(actual, page) {
				t.Fatalf("public execute differs from the ranked result")
			}
			columns, err := ExecuteColumnar(t.Context(), db, "default", mustParse(sql))
			if err != nil || columns == nil || !reflect.DeepEqual(*columns, columnarFromRows(generic)) {
				t.Fatalf("columnar execute differs from the generic result: %v", err)
			}
		})
	}

	isFallback := func(sql string) {
		t.Helper()
		if _, used, err := executeSimpleJoinFastPath(env, mustParse(sql).(*Select), nil); used || err != nil {
			t.Fatalf("ineligible ranked page handled=%t, err=%v for %q", used, err, sql)
		}
	}
	fallback := []string{
		query + "score",
		query + "r.bucket LIMIT 2",
		strings.Replace(query, "events AS e JOIN labels AS r", "labels AS r JOIN events AS e", 1) + "id LIMIT 2",
		strings.Replace(query, "AS score", "AS id", 1) + "id LIMIT 2",
		strings.Replace(query, "e.score AS score", "e.score+1 AS score", 1) + "score LIMIT 2",
	}
	for _, sql := range fallback {
		isFallback(sql)
	}
	// Reuse a parsed plan across a shape change and an in-place schema change.
	stmt := mustParse(query + "score LIMIT 2").(*Select)
	if _, used, err := executeSimpleJoinFastPath(env, stmt, nil); !used || err != nil {
		t.Fatalf("initial ranked page handled=%t, err=%v", used, err)
	}
	savedRows := left.Rows
	left.Rows = left.Rows[:hashJoinThreshold]
	if _, used, err := executeSimpleJoinFastPath(env, stmt, nil); used || err != nil {
		t.Fatalf("small left relation handled=%t, err=%v", used, err)
	}
	left.Rows = savedRows
	execSQL(t, db, "ALTER TABLE events RENAME COLUMN score TO rating")
	if _, used, err := executeSimpleJoinFastPath(env, stmt, nil); used || err != nil {
		t.Fatalf("renamed column handled=%t, err=%v", used, err)
	}
	if _, err := Execute(t.Context(), db, "default", stmt); err == nil || !strings.Contains(err.Error(), "score") {
		t.Fatalf("renamed column error=%v, want unknown score", err)
	}
}

func rankedStarJoinDB(t *testing.T) *storage.DB {
	t.Helper()
	db := starJoinDB(t)
	t.Cleanup(func() { _ = db.Close() })
	left, err := db.Get("default", "la")
	if err != nil {
		t.Fatal(err)
	}
	row := left.Rows[0]
	for len(left.Rows) <= hashJoinThreshold {
		left.Rows = append(left.Rows, row)
	}
	return db
}

func TestRankedJoinPageExtremeOffset(t *testing.T) {
	db := rankedStarJoinDB(t)
	stmt := mustParse(`SELECT la.id AS id FROM la JOIN rb ON la.id = rb.id ORDER BY id LIMIT 2`).(*Select)
	offset := math.MaxInt
	stmt.Offset = &offset
	env := ExecEnv{ctx: t.Context(), tenant: "default", db: db}
	page, used, err := executeSimpleJoinFastPath(env, stmt, nil)
	if err != nil || !used || len(page.Rows) != 0 {
		t.Fatalf("ranked join with extreme offset: page=%#v, handled=%t, err=%v", page, used, err)
	}
}

func TestRankedJoinPageProfile(t *testing.T) {
	db := rankedStarJoinDB(t)
	const query = `SELECT la.id AS id FROM la JOIN rb ON la.id = rb.id ORDER BY id DESC LIMIT 2 OFFSET 3`
	want := execSQL(t, db, query)
	got, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(query))
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("profiled result = %#v, error %v, want %#v", got, err, want)
	}
	stages := checkExecutionProfile(t, profile, 2)
	stageCounts := map[string]int64{
		"JOIN LOOKUP":      5,
		"JOIN PROBE/TOP-N": hashJoinThreshold + 1,
		"SORT":             5,
		"PROJECT":          2,
	}
	for operation, count := range stageCounts {
		stage := stages[operation]
		if stage.Calls != 1 || stage.Rows != count || stage.Parent < 1 ||
			profile.Stages[stage.Parent-1].Operation != "SELECT" {
			t.Fatalf("profile %s stage = %+v, want one call and %d rows under SELECT", operation, stage, count)
		}
	}

	explanation := execSQL(t, db, "EXPLAIN ANALYZE "+query)
	validateProfile(t, explanation, 2)
	for _, row := range explanation.Rows {
		operation := row["operation"].(string)
		if count, tracked := stageCounts[operation]; tracked && row["calls"] != nil {
			if row["calls"] != int64(1) || row["actual_rows"] != count {
				t.Fatalf("EXPLAIN stage %s = %v, want one call and %d rows", operation, row, count)
			}
			delete(stageCounts, operation)
		}
	}
	if len(stageCounts) != 0 {
		t.Fatalf("EXPLAIN stages missing: %v", stageCounts)
	}
}

func TestRankedJoinPageCancelledProbeProfile(t *testing.T) {
	db := rankedStarJoinDB(t)
	stmt := mustParse(`SELECT la.id AS id FROM la JOIN rb ON la.id = rb.id ORDER BY id LIMIT 2`).(*Select)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	profile := newQueryProfile()
	profile.statementLifecycle = true
	env, root := startQueryPhase(ExecEnv{ctx: ctx, tenant: "default", db: db, profile: profile}, "EXECUTE", "SELECT")
	plan, eligible, err := buildSimpleJoinPlan(env, stmt)
	if err != nil || !eligible {
		t.Fatalf("ranked plan eligible=%t, err=%v", eligible, err)
	}
	lookup, err := plan.rightRowsByKey(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := executeRankedJoinPage(env, stmt, plan, joinProbe{rows: plan.left.Rows}, lookup, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("ranked probe error = %v, want cancellation", err)
	}
	if profile.active != root {
		t.Fatal("canceled probe left its stage open")
	}
	root.finish(0)
	stages := checkExecutionProfile(t, profile.report(), 0)
	if probe := stages["JOIN PROBE/TOP-N"]; probe.Calls != 1 || probe.Rows != 0 || len(stages) != 2 {
		t.Fatalf("canceled probe profile = %v", stages)
	}
}
