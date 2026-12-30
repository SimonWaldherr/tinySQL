package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestPagedSequencePages(t *testing.T) {
	table := storage.NewTable("sites", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "data", Type: storage.BlobType}, {Name: "score", Type: storage.IntType},
	}, false)
	for i := -3; i <= 2050; i++ {
		table.Rows = append(table.Rows, []any{int64(i), []byte{byte(i)}, int64(i + 3)})
	}
	if err := table.CreateSecondaryIndex("sites_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	db := openPagedSpatialFixture(t, table)
	env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
	for _, tc := range []struct {
		predicate          string
		first, step, count int
		direct             bool
	}{
		{"id BETWEEN 1 AND 2048 ORDER BY id", 1, 1, 2048, true},
		{"id BETWEEN 1 AND 2048 ORDER BY id DESC LIMIT 10 OFFSET 4", 2044, -1, 10, true},
		{"id < 3 ORDER BY id LIMIT 2 OFFSET 3", 0, 1, 2, true},
		{"id > 2049 ORDER BY id DESC LIMIT 3", 2050, -1, 1, true},
		{"id BETWEEN 7 AND 2 ORDER BY id", 0, 1, 0, true},
		{"id BETWEEN 1 AND 4 ORDER BY id LIMIT 5 OFFSET 4", 0, 1, 0, true},
		{"id BETWEEN 0 AND 24 AND score>10 ORDER BY id LIMIT 2", 8, 1, 2, false},
		{"id BETWEEN 0 AND 24 ORDER BY score DESC LIMIT 2", 24, -1, 2, false},
	} {
		stmt := mustParseSelect(t, "SELECT id,data FROM sites WHERE "+tc.predicate)
		plan, ok, err := buildSimpleSelectPlan(env, stmt)
		if !ok || err != nil || plan.pagedSource == nil || (plan.pagedSource.sequence != nil) != tc.direct {
			t.Fatalf("%s: wrong plan, err=%v", tc.predicate, err)
		}
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || len(rs.Rows) != tc.count {
			t.Fatalf("%s: want %d rows: %v", tc.predicate, tc.count, err)
		}
		cs, err := ExecuteColumnar(t.Context(), db, "default", stmt)
		if err != nil || cs.RowCount != tc.count {
			t.Fatalf("%s: columnar result: %v", tc.predicate, err)
		}
		for i, r := range rs.Rows {
			want := tc.first + tc.step*i
			if r["id"] != int64(want) || cs.Values[0][i] != int64(want) || r["data"].([]byte)[0] != byte(want) || cs.Values[1][i].([]byte)[0] != byte(want) {
				t.Fatalf("%s: wrong row %d", tc.predicate, i)
			}
			cs.Values[1][i].([]byte)[0]++
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ExecuteColumnar(ctx, db, "default", mustParseSelect(t, "SELECT id FROM sites WHERE id BETWEEN 0 AND 40 ORDER BY id")); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
		t.Fatalf("unexpected table load or pin: %+v", stats)
	}
}
