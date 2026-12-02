package engine

import (
	"fmt"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestOrderedIntegerGroupPageMatchesCompleteResults(t *testing.T) {
	const groups, groupSize = 768, 3
	tests := []struct {
		name    string
		lastKey any
		ordered bool
	}{
		{name: "ordered", lastKey: groups - 1, ordered: true},
		{name: "late unordered key", lastKey: groups - 17},
		{name: "mixed int and int64 keys", lastKey: int64(groups - 1)},
		{name: "nullable key", lastKey: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := storage.NewDB()
			t.Cleanup(func() { _ = db.Close() })
			table := storage.NewTable("ordered_groups", []storage.Column{
				{Name: "g", Type: storage.IntType}, {Name: "v", Type: storage.Float64Type},
			}, false)
			for group := range groups {
				for i := range groupSize {
					var value any = group + i
					if group%11 == 0 {
						value = nil
					} else if group%3 == 0 && i == 1 {
						value = big.NewRat(int64(group), 3)
					}
					table.Rows = append(table.Rows, []any{group, value})
				}
			}
			table.Rows[len(table.Rows)-1][0] = tt.lastKey
			if err := db.Put("default", table); err != nil {
				t.Fatal(err)
			}
			for _, order := range []string{"n, total DESC NULLS FIRST", "n, g DESC NULLS LAST"} {
				query := `SELECT g, COUNT(*) AS n, SUM(v) AS total, MIN(v) AS low, COUNT(DISTINCT v) AS distinct_count
					FROM ordered_groups GROUP BY g ORDER BY ` + order
				page, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(query+" LIMIT 20 OFFSET 11"))
				if err != nil {
					t.Fatal(err)
				}
				if used := profiledOrderedIntegerGroupPage(profile); used != tt.ordered {
					t.Fatalf("used ordered group path = %t, want %t", used, tt.ordered)
				}
				// A WHERE predicate forces the ordinary hash aggregate, while
				// preserving the same ordered paged results, including mixed
				// decimal and integer SUM sort values.
				fallback := strings.Replace(query, "GROUP BY", "WHERE 1=1 GROUP BY", 1)
				want := execSQL(t, db, fallback+" LIMIT 20 OFFSET 11")
				if !reflect.DeepEqual(page, want) {
					t.Fatalf("ordered page = %v, want %v", page.Rows, want.Rows)
				}
				complete := execSQL(t, db, query)
				if !reflect.DeepEqual(page.Rows, complete.Rows[11:31]) {
					t.Fatalf("ordered page = %v, want full sort slice %v", page.Rows, complete.Rows[11:31])
				}
			}
		})
	}
}

func TestOrderedIntegerGroupPageChecksLateAggregateErrors(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("ordered_groups", []storage.Column{
		{Name: "g", Type: storage.IntType}, {Name: "v", Type: storage.IntType},
	}, false)
	for group := range aggregateBatchMinRows {
		table.Rows = append(table.Rows, []any{group, 1})
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		badRow int
		offset int
	}{
		{badRow: len(table.Rows) - 1},
		{badRow: 0, offset: len(table.Rows) - 20},
	} {
		table.Rows[tt.badRow][1] = 0
		stmt := mustParse(fmt.Sprintf(`SELECT g, SUM(1 / v) AS total FROM ordered_groups GROUP BY g ORDER BY g LIMIT 1 OFFSET %d`, tt.offset))
		_, profile, err := ExecuteWithProfile(t.Context(), db, "default", stmt)
		if err == nil || !profiledOrderedIntegerGroupPage(profile) {
			t.Fatalf("offset %d: ordered group page profile = %v, error = %v", tt.offset, profile.Stages, err)
		}
		table.Rows[tt.badRow][1] = 1
	}
}

func TestOrderedIntegerGroupPageMixedNumericRanking(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("mixed_group_keys", []storage.Column{
		{Name: "g", Type: storage.IntType}, {Name: "v", Type: storage.Float64Type},
	}, false)
	special := []any{
		nil, math.NaN(), math.Inf(-1), math.Inf(1), math.Copysign(0, -1), 0.0,
		int64(math.MinInt64), float64(math.MinInt64), int64(math.MaxInt64), float64(math.MaxInt64),
		int64(1<<53) + 1, float64(1 << 53), big.NewRat(1<<53, 1),
		big.NewRat(-1, 3), big.NewRat(1, 3),
	}
	for group := range aggregateBatchMinRows {
		var value any = 0.25
		if group < len(special) {
			value = special[group]
		}
		table.Rows = append(table.Rows, []any{group, value})
		if group%16 == 0 {
			table.Rows = append(table.Rows, []any{group, value})
		}
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	for _, order := range []string{"total", "mean DESC NULLS FIRST, g DESC", "n, lo DESC NULLS LAST, g", "n"} {
		query := `SELECT g, SUM(v) AS total, AVG(v) AS mean, COUNT(v) AS n, MIN(v) AS lo
			FROM mixed_group_keys GROUP BY g ORDER BY ` + order
		full := execSQL(t, db, query)
		for _, bounds := range [][2]int{{1, 20}, {len(full.Rows) - 40, 20}, {len(full.Rows) - 7, 20}, {len(full.Rows) - 14, -1}} {
			offset, limit := bounds[0], bounds[1]
			sql := query + fmt.Sprintf(" OFFSET %d", offset)
			end := len(full.Rows)
			if limit >= 0 {
				sql = fmt.Sprintf("%s LIMIT %d OFFSET %d", query, limit, offset)
				end = min(end, offset+limit)
			}
			page, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(sql))
			if err != nil || !profiledOrderedIntegerGroupPage(profile) {
				t.Fatalf("%s: ordered page profile = %v, error = %v", sql, profile.Stages, err)
			}
			if len(page.Rows) != end-offset {
				t.Fatalf("%s: %d rows, want %d", sql, len(page.Rows), end-offset)
			}
			for i, row := range page.Rows {
				// Compare group identities instead of NaN result cells.
				if want := full.Rows[i+offset]["g"]; row["g"] != want {
					t.Fatalf("%s: group %v at position %d, want %v", sql, row["g"], i, want)
				}
			}
		}
	}

	// A decrease late in the scan, past the order sample, must fall back.
	table.Rows[len(table.Rows)-2][0] = 0
	query := `SELECT g, COUNT(*) AS n FROM mixed_group_keys GROUP BY g ORDER BY n, g`
	full := execSQL(t, db, query)
	offset := len(full.Rows) - 40
	stmt := mustParse(fmt.Sprintf("%s LIMIT 20 OFFSET %d", query, offset))
	page, profile, err := ExecuteWithProfile(t.Context(), db, "default", stmt)
	if err != nil || profiledOrderedIntegerGroupPage(profile) {
		t.Fatalf("unordered suffix profile = %v, error = %v", profile.Stages, err)
	}
	if !reflect.DeepEqual(page.Rows, full.Rows[offset:offset+20]) {
		t.Fatalf("unordered suffix = %v, want %v", page.Rows, full.Rows[offset:offset+20])
	}
}

func BenchmarkOrderedIntegerGroupPageFallback(b *testing.B) {
	for _, tt := range []struct {
		name   string
		groups int
	}{
		{name: "single", groups: 1},
		{name: "sparse", groups: 4},
	} {
		b.Run(tt.name, func(b *testing.B) {
			const rows = 10000
			db := storage.NewDB()
			b.Cleanup(func() { _ = db.Close() })
			table := storage.NewTable("ordered_groups", []storage.Column{
				{Name: "g", Type: storage.IntType}, {Name: "v", Type: storage.IntType},
			}, false)
			for i := range rows {
				table.Rows = append(table.Rows, []any{(i / (rows / tt.groups)) * 10000, i})
			}
			if err := db.Put("default", table); err != nil {
				b.Fatal(err)
			}
			runBench(b, db, `SELECT g, COUNT(*) AS n, SUM(v) AS total FROM ordered_groups
				GROUP BY g ORDER BY n, total DESC, g LIMIT 3`)
		})
	}
}

func profiledOrderedIntegerGroupPage(profile QueryProfile) bool {
	return slices.ContainsFunc(profile.Stages, func(stage QueryStage) bool {
		return stage.Detail == "bounded page over ordered integer groups"
	})
}
