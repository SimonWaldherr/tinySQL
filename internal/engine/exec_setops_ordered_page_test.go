package engine

import (
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestOrderedUnionAllPageMatchesMaterializedResults(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	columns := []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "label", Type: storage.TextType},
		{Name: "weight", Type: storage.InterfaceType},
	}
	values := []any{nil, -1.0, math.Copysign(0, -1), 0, int64(1<<53) + 1,
		float64(1 << 53), big.NewRat(1<<53, 1), "a", int64(math.MaxInt64), float64(math.MaxInt64)}
	for side, name := range []string{"union_live", "union_archive"} {
		table := storage.NewTable(name, columns, false)
		for i := range 128 {
			// Both sides repeat the same keys and IDs. Different labels expose
			// the encounter order across terms when all sort keys tie.
			table.Rows = append(table.Rows, []any{i % 7, fmt.Sprintf("%s-%03d", name, i), values[(i+side)%len(values)]})
		}
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
	}

	const left = `SELECT l.id AS item, l.label AS label, l.weight AS ranked FROM union_live AS l`
	const right = `SELECT a.id AS archive_id, a.label AS archive_label, a.weight AS archive_score FROM union_archive AS a`
	for _, tail := range []string{
		"ORDER BY archive_score NULLS FIRST LIMIT 20 OFFSET 7",
		"ORDER BY ARCHIVE_SCORE DESC NULLS LAST, item DESC LIMIT 20 OFFSET 53",
		"ORDER BY item LIMIT 5",
	} {
		t.Run(tail, func(t *testing.T) {
			sql := left + " UNION ALL " + right + " " + tail
			got, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(sql))
			if err != nil || !profiledOrderedUnionAllPage(profile) {
				t.Fatalf("expected bounded UNION ALL page, err = %v", err)
			}
			want := execSQL(t, db, left+" WHERE 1=1 UNION ALL "+right+" "+tail)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("bounded page differs from materialized UNION ALL: got %v, want %v", got.Rows, want.Rows)
			}
		})
	}
	// An alias in a later term must not shadow a different left-hand column.
	shadowedRight := strings.Replace(right, "AS archive_score", "AS item", 1)
	const tail = " ORDER BY item LIMIT 5 OFFSET 5"
	got, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(left+" UNION ALL "+shadowedRight+tail))
	if err != nil || !profiledOrderedUnionAllPage(profile) {
		t.Fatalf("expected bounded UNION ALL page with conflicting aliases, err = %v", err)
	}
	want := execSQL(t, db, left+" WHERE 1=1 UNION ALL "+shadowedRight+tail)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("conflicting aliases: got %v, want %v", got.Rows, want.Rows)
	}
	const third = `SELECT a.id AS third_id, a.weight AS third_label, a.weight AS third_score FROM union_archive AS a`
	const chainPage = " ORDER BY third_id DESC LIMIT 20 OFFSET 11"
	chain := " UNION ALL " + right + " UNION ALL " + third + chainPage
	got, profile, err = ExecuteWithProfile(t.Context(), db, "default", mustParse(left+chain))
	if err != nil || !profiledOrderedUnionAllPage(profile) {
		t.Fatalf("expected bounded UNION ALL chain page, err = %v", err)
	}
	want = execSQL(t, db, left+" WHERE 1=1"+chain)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("three terms with tied keys: got %v, want %v", got.Rows, want.Rows)
	}

	for _, sql := range []string{
		left + " UNION ALL " + right + " ORDER BY ranked LIMIT 200",
		left + " UNION " + right + " ORDER BY ranked LIMIT 7",
		left + " UNION ALL " + right + " UNION " + third + " ORDER BY third_id LIMIT 7",
		left + " UNION ALL " + right + " ORDER BY ranked LIMIT 0",
		`SELECT label AS s FROM union_live UNION ALL SELECT label AS "ſ" FROM union_archive ORDER BY s NULLS FIRST LIMIT 7`,
	} {
		_, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(sql))
		if err != nil || profiledOrderedUnionAllPage(profile) {
			t.Fatalf("expected materialized set operation for %q, err = %v", sql, err)
		}
	}
}

func profiledOrderedUnionAllPage(profile QueryProfile) bool {
	for _, stage := range profile.Stages {
		if stage.Detail == "bounded UNION ALL page" && stage.Rows > 0 {
			return true
		}
	}
	return false
}
