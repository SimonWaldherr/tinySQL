package engine

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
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

// Secondary key order deliberately disagrees with physical order. Include
// enough wide values to stop a descending batch at the payload boundary.
func TestPagedSequenceSelection(t *testing.T) {
	table := storage.NewTable("sites", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "x", Type: storage.IntType}, {Name: "y", Type: storage.IntType}, {Name: "data", Type: storage.BlobType},
	}, false)
	const count = 4111
	for i := range count {
		data := []byte{byte(i)}
		if i%83 == 0 {
			data = append(data, make([]byte, 130<<10)...)
		}
		table.Rows = append(table.Rows, []any{int64(i - 2000), int64(i % 53), int64(i / 53), data})
	}
	if err := table.CreateSecondaryIndex("coords", []string{"x", "y"}, true); err != nil {
		t.Fatal(err)
	}
	if err := table.CreateSecondaryIndex("sites_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	db := openPagedSpatialFixture(t, table)
	for _, tc := range []struct {
		query  string
		sparse bool
	}{
		{"SELECT id AS key_id FROM sites WHERE x BETWEEN 2 AND 48 AND y BETWEEN 1 AND 75 ORDER BY id", false},
		{"SELECT id,data FROM sites WHERE x BETWEEN 2 AND 48 AND id > -1450 ORDER BY id DESC", false},
		{"SELECT y,id,x FROM sites WHERE x BETWEEN 3 AND 6 AND y BETWEEN 11 AND 14 ORDER BY id DESC", true},
		{"SELECT id FROM sites WHERE x BETWEEN 3 AND 6 AND y BETWEEN 11 AND 14 ORDER BY id", true},
		{"SELECT id FROM sites WHERE x BETWEEN 92 AND 95 ORDER BY id", true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmt := mustParseSelect(t, tc.query)
			want, err := ExecuteColumnar(t.Context(), db, "default", stmt)
			if err != nil {
				t.Fatal(err)
			}
			var cursor *SequenceCursor
			_, got, err := QueryColumnarWithReadGuard(t.Context(), db, "default", stmt, new(sync.RWMutex), &cursor)
			if err != nil || cursor == nil || cursor.selection == nil || (cursor.selection.bitmap == nil) != tc.sparse {
				t.Fatalf("selection: %v, %v", cursor, err)
			}
			if !slices.Equal(got.Cols, want.Cols) {
				t.Fatalf("columns: %v", got.Cols)
			}
			seen := 0
			for {
				end := seen + got.RowCount
				if end > want.RowCount || (got.RowCount == 0 && !cursor.Done()) {
					t.Fatalf("invalid batch ending at %d", end)
				}
				for j, col := range got.Values {
					if !reflect.DeepEqual(col, want.Values[j][seen:end]) {
						t.Fatalf("wrong column %d at row %d", j, seen)
					}
				}
				seen = end
				if cursor.Done() {
					break
				}
				if err := cursor.Read(t.Context(), got); err != nil {
					t.Fatal(err)
				}
			}
			if seen != want.RowCount {
				t.Fatalf("got %d rows, want %d", seen, want.RowCount)
			}
			if err := cursor.Read(t.Context(), got); err != nil || got.RowCount != 0 {
				t.Fatalf("EOF: %v", err)
			}
		})
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
		t.Fatalf("unexpected table load or pin: %+v", stats)
	}
}
