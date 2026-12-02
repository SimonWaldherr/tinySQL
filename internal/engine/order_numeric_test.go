package engine

import (
	"cmp"
	"math"
	"math/big"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestNumericOrderComparesExactValues(t *testing.T) {
	const large = 1 << 53
	halfAboveLarge := big.NewRat(2*large+1, 2)
	groups := [][]any{
		{math.NaN(), math.Float64frombits(0x7ff8000000000001)},
		{math.Inf(-1)},
		{int64(math.MinInt64), float64(math.MinInt64), big.NewRat(math.MinInt64, 1)},
		{big.NewRat(-3, 2), -1.5},
		{-1, int64(-1), -1.0, big.NewRat(-1, 1)},
		{0, int64(0), math.Copysign(0, -1), big.NewRat(0, 1)},
		{big.NewRat(1, 10)},
		{0.1},
		{int64(large), float64(large), big.NewRat(large, 1)},
		{halfAboveLarge, *halfAboveLarge},
		{int64(large + 1), big.NewRat(large+1, 1)},
		{int64(math.MaxInt64)},
		{float64(math.MaxInt64)},
		{math.Inf(1)},
	}
	for i, left := range groups {
		for j, right := range groups {
			want := cmp.Compare(i, j)
			for _, a := range left {
				for _, b := range right {
					if asc, desc := compareOrderedValue(a, b, false), compareOrderedValue(a, b, true); asc != want || desc != -want {
						t.Fatalf("order for %T(%v), %T(%v) = %d / %d, want %d / %d", a, a, b, b, asc, desc, want, -want)
					}
					af, aFloat := a.(float64)
					bf, bFloat := b.(float64)
					if aFloat && bFloat && cmp.Compare(orderedFloatKey(af), orderedFloatKey(bf)) != want {
						t.Fatalf("encoded float keys for %v, %v disagree with order %d", af, bf, want)
					}
				}
			}
		}
	}
}

func TestMixedNumericOrderPagesMatchFullSort(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("mixed_order", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "k", Type: storage.IntType},
	}, false)
	table.Rows = [][]any{{1, 8}, {2, big.NewRat(3, 2)}, {3, 2.0}}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		"SELECT id,k FROM mixed_order ORDER BY k",
		"SELECT id,k FROM (SELECT id,k FROM mixed_order) AS q ORDER BY k",
		"WITH q AS (SELECT id,k FROM mixed_order) SELECT id,k FROM q ORDER BY k",
		"SELECT id,SUM(k) AS total FROM mixed_order GROUP BY id ORDER BY total",
	} {
		full := execSQL(t, db, query)
		page := execSQL(t, db, query+" LIMIT 1")
		if len(full.Rows) != 3 || full.Rows[0]["id"] != 2 || full.Rows[1]["id"] != 3 ||
			!reflect.DeepEqual(page.Rows, full.Rows[:1]) {
			t.Fatalf("%s: full %v, page %v", query, full.Rows, page.Rows)
		}
	}
}

func TestNumericWindowPeersFollowSortOrder(t *testing.T) {
	const large = 1 << 53
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("rank_keys", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "k", Type: storage.IntType},
	}, false)
	table.Rows = [][]any{
		{1, int64(large + 1)}, {2, float64(large)}, {3, int64(large)}, {4, big.NewRat(2*large+1, 2)},
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	got := execSQL(t, db, `SELECT id, RANK() OVER (ORDER BY k) AS r,
		COUNT(*) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND CURRENT ROW) AS peers
		FROM rank_keys ORDER BY id`)
	want := []Row{
		{"id": 1, "r": 4, "peers": 1}, {"id": 2, "r": 1, "peers": 2},
		{"id": 3, "r": 1, "peers": 2}, {"id": 4, "r": 3, "peers": 1},
	}
	if !reflect.DeepEqual(got.Rows, want) {
		t.Fatalf("window rows %v, want %v", got.Rows, want)
	}
}

func TestFloatOrderWithNaNMatchesFullSort(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("float_keys", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "k", Type: storage.Float64Type},
	}, false)
	table.Rows = [][]any{{1, 1.0}, {2, math.NaN()}, {3, 0.0}}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		order       string
		first, last int
	}{{"ASC", 2, 1}, {"DESC", 1, 2}} {
		query := "SELECT id FROM float_keys ORDER BY k " + tt.order
		full := execSQL(t, db, query)
		page := execSQL(t, db, query+" LIMIT 1 OFFSET 1")
		if len(full.Rows) != 3 || full.Rows[0]["id"] != tt.first || full.Rows[1]["id"] != 3 ||
			full.Rows[2]["id"] != tt.last || !reflect.DeepEqual(page.Rows, full.Rows[1:2]) {
			t.Fatalf("%s: full %v, page %v", query, full.Rows, page.Rows)
		}
	}
}
