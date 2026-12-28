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

func TestDenseIntegerGroupPageMatchesCompleteResults(t *testing.T) {
	const groups, groupSize = 768, 3
	tests := []struct {
		name        string
		overrideKey any
		dense       bool
	}{
		{name: "dense signed keys", dense: true},
		{name: "wide range", overrideKey: 1000000},
		{name: "mixed int and int64 keys", overrideKey: int64(11)},
		{name: "nullable key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := storage.NewDB()
			t.Cleanup(func() { _ = db.Close() })
			table := storage.NewTable("shuffled_groups", []storage.Column{
				{Name: "g", Type: storage.IntType}, {Name: "v", Type: storage.Float64Type},
			}, false)
			for i := range groups * groupSize {
				key := i*313%groups - groups/2
				var value any = [groupSize]float64{1e16, -1e16, 1}[i/groups]
				if key%11 == 0 {
					value = nil
				} else if key%3 == 0 {
					value = big.NewRat(int64(key+i/groups), 3)
				}
				table.Rows = append(table.Rows, []any{key, value})
			}
			if !tt.dense {
				table.Rows[len(table.Rows)-2][0] = tt.overrideKey
			}
			if err := db.Put("default", table); err != nil {
				t.Fatal(err)
			}
			for _, order := range []string{"n DESC, total DESC NULLS FIRST", "total DESC NULLS LAST, g DESC"} {
				query := `SELECT g, COUNT(*) AS n, COUNT(v) AS present, SUM(v) AS total, AVG(v) AS mean
					FROM shuffled_groups GROUP BY g ORDER BY ` + order
				page, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(query+" LIMIT 20 OFFSET 11"))
				if err != nil {
					t.Fatal(err)
				}
				if got := usedDenseIntegerGroupPage(profile); got != tt.dense {
					t.Fatalf("used dense integer page = %t, want %t", got, tt.dense)
				}
				complete := execSQL(t, db, query)
				if !reflect.DeepEqual(page.Cols, complete.Cols) || !reflect.DeepEqual(page.Rows, complete.Rows[11:31]) {
					t.Fatalf("dense page = %v, want %v", page.Rows, complete.Rows[11:31])
				}
				fallback := strings.Replace(query, "GROUP BY", "WHERE 1=1 GROUP BY", 1)
				want := execSQL(t, db, fallback+" LIMIT 20 OFFSET 11")
				if !reflect.DeepEqual(page, want) {
					t.Fatalf("dense page = %v, want fallback page %v", page.Rows, want.Rows)
				}
			}
		})
	}
}

func TestDenseIntegerGroupPagePreservesExpressionErrors(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("shuffled_groups", []storage.Column{
		{Name: "g", Type: storage.IntType}, {Name: "v", Type: storage.IntType},
	}, false)
	for i := range aggregateBatchMinRows {
		table.Rows = append(table.Rows, []any{i * 313 % aggregateBatchMinRows, 1})
	}
	table.Rows[len(table.Rows)-1][1] = 0
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	stmt := mustParse(`SELECT g, SUM(1 / v) AS total FROM shuffled_groups GROUP BY g ORDER BY g LIMIT 1`)
	_, profile, err := ExecuteWithProfile(t.Context(), db, "default", stmt)
	if err == nil || usedDenseIntegerGroupPage(profile) {
		t.Fatalf("shuffled group expression profile = %v, error = %v", profile.Stages, err)
	}
}

func TestDenseIntegerGroupRowLinkWidthBoundary(t *testing.T) {
	const distinct = 16001
	for _, rowCount := range []int{math.MaxUint16, math.MaxUint16 + 1} {
		t.Run(fmt.Sprint(rowCount), func(t *testing.T) {
			cells := make([][1]any, rowCount)
			rows := make([][]any, rowCount)
			for i := range rows {
				cells[i][0] = i%distinct - distinct/2
				rows[i] = cells[i][:]
			}
			groups, count, err := buildDenseIntegerGroupRows(t.Context(), rows, 0, nil, 1)
			if err != nil || groups == nil || count != distinct {
				t.Fatalf("dense groups = %v, count = %d, error = %v", groups != nil, count, err)
			}
			if got, want := groups.starts16 != nil, rowCount == math.MaxUint16; got != want {
				t.Fatalf("compact link storage = %v, want %v", got, want)
			}
			for head := range distinct {
				key := rows[head][0].(int)
				link := groups.firstRow(key)
				for want := head + 1; want <= rowCount; want += distinct {
					if link != want {
						t.Fatalf("key %d: link = %d, want %d", key, link, want)
					}
					link = groups.nextRow(link)
				}
				if link != 0 {
					t.Fatalf("key %d: last successor = %d, want 0", key, link)
				}
			}
		})
	}
}

func usedDenseIntegerGroupPage(profile QueryProfile) bool {
	return slices.ContainsFunc(profile.Stages, func(stage QueryStage) bool {
		return stage.Detail == "bounded page over dense integer groups"
	})
}

func TestIntegerGroupGrid(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	table := storage.NewTable("cells", []storage.Column{
		{Name: "x", Type: storage.IntType}, {Name: "y", Type: storage.IntType}, {Name: "v", Type: storage.FloatType},
	}, false)
	for i := range 8192 {
		var v any = float64(i % 13)
		if i%19 == 0 {
			v = nil
		}
		table.Rows = append(table.Rows, []any{i%13 - 6, math.MaxInt - i%17, v})
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	grid, err := integerGroupGrid(t.Context(), table.Rows, 0, 1)
	if err != nil || len(grid.slots) != 13*17 {
		t.Fatalf("grid has %d slots, err %v", len(grid.slots), err)
	}
	const base = "SELECT x,y,COUNT(*) AS n, COUNT(v) AS valid, SUM(v) AS total, AVG(v) AS mean, MAX(v) AS high FROM cells "
	for _, suffix := range []string{"GROUP BY x,y", "GROUP BY y,x ORDER BY n DESC,x,y LIMIT 16 OFFSET 7"} {
		got := execSQL(t, db, base+suffix)
		want := execSQL(t, db, base+"WHERE 1=1 "+suffix)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("grid and hash results differ for %s", suffix)
		}
	}
	for _, last := range [][]any{{nil, 1}, {int64(1), math.MaxInt}, {math.MinInt, math.MaxInt}, {0, math.MinInt}, {1}, {100, math.MaxInt - 100}} {
		table.Rows[len(table.Rows)-1] = last
		grid, err = integerGroupGrid(t.Context(), table.Rows, 0, 1)
		if err != nil || grid.slots != nil {
			t.Fatalf("expected fallback for %v, got %d slots, %v", last, len(grid.slots), err)
		}
	}
}
