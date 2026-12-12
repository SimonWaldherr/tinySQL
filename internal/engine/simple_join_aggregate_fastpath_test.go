// Tests for grouped equi-joins over columns from either side.
package engine

import (
	"context"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func setupJoinAggTables(t *testing.T) *storage.DB {
	t.Helper()
	db := storage.NewDB()
	execSQL(t, db, `CREATE TABLE orders (id INT, cust_id INT, amount FLOAT)`)
	execSQL(t, db, `CREATE TABLE custs (id INT, name TEXT)`)
	for _, sql := range []string{
		`INSERT INTO custs VALUES (1, 'alice')`,
		`INSERT INTO custs VALUES (2, 'bob')`,
		`INSERT INTO orders VALUES (100, 1, 10.0)`,
		`INSERT INTO orders VALUES (101, 1, 20.0)`,
		`INSERT INTO orders VALUES (102, 2, 5.0)`,
	} {
		execSQL(t, db, sql)
	}
	return db
}

// rowsByKey indexes rows by a column value for order-independent assertions,
// since GROUP BY result order is not guaranteed by SQL semantics and this
// fast path does not attempt to replicate the generic hash-join's
// size-dependent probe/build row order.
func rowsByKey(rows []Row, key string) map[any]Row {
	out := make(map[any]Row, len(rows))
	for _, r := range rows {
		out[r[key]] = r
	}
	return out
}

func TestJoinAggregateFastPathEligibility(t *testing.T) {
	db := setupJoinAggTables(t)
	env := ExecEnv{ctx: context.Background(), tenant: "default", db: db}

	cases := []struct {
		name   string
		sql    string
		wantOK bool
	}{
		{"group by left equi-join column with count/sum", `SELECT o.cust_id, COUNT(*) AS n, SUM(o.amount) AS total FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id`, true},
		{"group by right side column", `SELECT c.name, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY c.name`, true},
		{"having disqualifies", `SELECT o.cust_id, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id HAVING COUNT(*) > 1`, false},
		{"unordered two-column group", `SELECT o.cust_id, c.name, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id, c.name`, false},
		{"ordered two-column group", `SELECT o.cust_id, c.name, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id, c.name ORDER BY n`, true},
		{"computed group", `SELECT o.cust_id, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id, c.id+1 ORDER BY n`, false},
		{"ungrouped projection", `SELECT o.id, c.name, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id, c.name ORDER BY n`, false},
		{"non-equi join disqualifies", `SELECT o.cust_id, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id > c.id GROUP BY o.cust_id`, false},
		{"extra join predicate disqualifies", `SELECT o.cust_id, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id AND c.id > 0 GROUP BY o.cust_id`, false},
		{"order without limit", `SELECT o.cust_id, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id ORDER BY n`, true},
		{"limit without order disqualifies", `SELECT o.cust_id, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id LIMIT 1`, false},
		{"projected order key", `SELECT o.cust_id, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id ORDER BY n LIMIT 1`, true},
		{"unprojected order key disqualifies", `SELECT o.cust_id, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id ORDER BY c.id LIMIT 1`, false},
		{"unqualified join key disqualifies", `SELECT o.cust_id, COUNT(*) AS n FROM orders o JOIN custs c ON cust_id = c.id GROUP BY o.cust_id ORDER BY n LIMIT 1`, false},
		{"unqualified aggregate key disqualifies", `SELECT o.cust_id, SUM(amount) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id ORDER BY n LIMIT 1`, false},
		{"aggregate expression disqualifies", `SELECT o.cust_id, SUM(o.amount+1) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id ORDER BY n LIMIT 1`, false},
		{"unpaged aggregate expression", `SELECT c.name, SUM(o.amount + c.id) FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY c.name`, true},
		{"duplicate output name disqualifies", `SELECT o.cust_id AS n, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id ORDER BY n LIMIT 1`, false},
		{"distinct disqualifies", `SELECT DISTINCT o.cust_id, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id`, false},
		{"bare column not matching group key disqualifies", `SELECT o.id, COUNT(*) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id`, false},
		{"count distinct disqualifies", `SELECT o.cust_id, COUNT(DISTINCT o.id) AS n FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id`, false},
		{"no aggregate disqualifies", `SELECT o.cust_id FROM orders o JOIN custs c ON o.cust_id = c.id GROUP BY o.cust_id`, false},
		{"no group by disqualifies (plain join fast path's shape)", `SELECT o.cust_id, o.amount FROM orders o JOIN custs c ON o.cust_id = c.id`, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt := mustParse(tc.sql).(*Select)
			_, ok, err := buildSimpleJoinAggregatePlan(env, stmt)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if ok != tc.wantOK {
				t.Fatalf("eligibility = %v, want %v for %s", ok, tc.wantOK, tc.sql)
			}
		})
	}
}

func TestRankedJoinAggregatePageMatchesGeneric(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	orders := storage.NewTable("orders", []storage.Column{
		{Name: "cust_id", Type: storage.IntType}, {Name: "amount", Type: storage.Float64Type},
	}, false)
	custs := storage.NewTable("custs", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "label", Type: storage.IntType},
	}, false)
	const groups = 132
	for i := range groups {
		key := (i * 73) % groups
		var label any = key
		if key == 3 {
			label = nil
		}
		// Duplicated right keys exercise match chaining. The int64 key
		// shares a numeric value with one of the int keys.
		custs.Rows = append(custs.Rows, []any{key, label}, []any{key, label})
	}
	custs.Rows = append(custs.Rows, []any{int64(1), -1}, []any{nil, -2})
	for i := range groups * 4 {
		key := (i * 53) % groups
		var amount any = [4]float64{1e16, -1e16, 1, 1}[i/groups]
		if key%19 == 0 {
			amount = nil
		}
		orders.Rows = append(orders.Rows, []any{key, amount})
	}
	orders.Rows = append(orders.Rows, []any{int64(1), 7.0}, []any{nil, 12.0})
	for _, table := range []*storage.Table{orders, custs} {
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
	}

	env := ExecEnv{ctx: t.Context(), tenant: "default", db: db}
	const query = `SELECT c.label AS label, COUNT(*) AS n, COUNT(o.amount) AS present,
		SUM(o.amount) AS total, AVG(o.amount) AS mean, MAX(o.amount) AS largest,
		COUNT(c.label) AS labels_present, SUM(c.label) AS label_total, MIN(c.label) AS least_label
		FROM orders AS o JOIN custs AS c ON c.id = o.cust_id GROUP BY c.label ORDER BY `
	for _, tail := range []string{
		"n DESC LIMIT 10 OFFSET 1",
		"total DESC NULLS FIRST, label LIMIT 10 OFFSET 2",
		"total DESC NULLS LAST, label DESC LIMIT 5 OFFSET 120",
		"label NULLS FIRST LIMIT 10 OFFSET 200",
		"total DESC NULLS LAST, label DESC LIMIT 140",
	} {
		t.Run(tail, func(t *testing.T) {
			sql := query + tail
			page, used, err := executeSimpleJoinAggregateFastPath(env, mustParse(sql).(*Select), nil)
			if err != nil || !used {
				t.Fatalf("ranked join page handled=%t, err=%v", used, err)
			}
			generic := execSQL(t, db, strings.Replace(sql, "GROUP BY", "WHERE 1=1 GROUP BY", 1))
			actual := execSQL(t, db, sql)
			if !reflect.DeepEqual(page, generic) || !reflect.DeepEqual(actual, generic) {
				t.Fatalf("ranked page = %#v, actual = %#v, generic = %#v", page, actual, generic)
			}
			columns, err := ExecuteColumnar(t.Context(), db, "default", mustParse(sql))
			if err != nil || columns == nil || !reflect.DeepEqual(*columns, columnarFromRows(generic)) {
				t.Fatalf("columnar execute differs from the generic result: %v", err)
			}
		})
	}

	for _, tt := range []struct {
		name string
		sql  string
	}{
		{"small inputs", query + "n LIMIT 2"},
		{"non-native key", query + "n LIMIT 2"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			before := orders.Rows
			t.Cleanup(func() { orders.Rows = before })
			switch tt.name {
			case "small inputs":
				orders.Rows = orders.Rows[:hashJoinThreshold]
			case "non-native key":
				orders.Rows = append(orders.Rows, []any{big.NewRat(1, 1), 5.0})
			}
			if _, used, err := executeSimpleJoinAggregateFastPath(env, mustParse(tt.sql).(*Select), nil); used || err != nil {
				t.Fatalf("ineligible ranked join page handled=%t, err=%v", used, err)
			}
		})
	}

	// Reuse a parsed statement after in-place schema changes to check that
	// the qualified column bindings are resolved against the new schema.
	s := mustParse(query + "n LIMIT 2").(*Select)
	if _, used, err := executeSimpleJoinAggregateFastPath(env, s, nil); !used || err != nil {
		t.Fatalf("initial ranked join page handled=%t, err=%v", used, err)
	}
	execSQL(t, db, "ALTER TABLE orders RENAME COLUMN amount TO price")
	if _, used, err := executeSimpleJoinAggregateFastPath(env, s, nil); used || err != nil {
		t.Fatalf("renamed column ranked join page handled=%t, err=%v", used, err)
	}
	if _, err := Execute(t.Context(), db, "default", s); err == nil || !strings.Contains(err.Error(), "o.amount") {
		t.Fatalf("renamed column error = %v, want unknown o.amount", err)
	}
}

func TestOrderedJoinAggregateProbeOrder(t *testing.T) {
	db := setupJoinAggTables(t)
	t.Cleanup(func() { _ = db.Close() })
	orders, err := db.Get("default", "orders")
	if err != nil {
		t.Fatal(err)
	}
	custs, err := db.Get("default", "custs")
	if err != nil {
		t.Fatal(err)
	}
	orders.Rows, custs.Rows = nil, nil
	for i := range 600 {
		// Different encounter orders matter for equal counts. Each key
		// matches two rows, including groups with NULL labels.
		orders.Rows = append(orders.Rows, []any{i % 3, i / 2, float64(i)})
		custs.Rows = append(custs.Rows, []any{299 - i/2, [4]any{"A", "B", nil, ""}[i%4]})
	}
	allOrders := append(orders.Rows, []any{1, 0, nil})
	const query = `SELECT c.name, o.id, COUNT(*) AS n, SUM(o.amount) AS total, AVG(c.id) AS mean
		FROM orders o JOIN custs c ON c.id = o.cust_id GROUP BY o.id, c.name ORDER BY n DESC`
	env := ExecEnv{ctx: t.Context(), tenant: "default", db: db}
	for _, tail := range []string{"", " LIMIT 5 OFFSET 2"} {
		stmt := mustParse(query + tail).(*Select)
		// Reuse the same statement as the build and probe sides switch.
		for _, size := range []int{600, 601, 599} {
			orders.Rows = allOrders[:size]
			orders.Version++
			got, used, err := executeSimpleJoinAggregateFastPath(env, stmt, nil)
			if err != nil || !used {
				t.Fatalf("orders=%d, handled=%t, err=%v", size, used, err)
			}
			want := execSQL(t, db, strings.Replace(query+tail, "GROUP BY", "WHERE 1=1 GROUP BY", 1))
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("orders=%d: grouped join = %#v, want %#v", size, got, want)
			}
			columns, err := ExecuteColumnar(t.Context(), db, "default", stmt)
			if err != nil || columns == nil || !reflect.DeepEqual(*columns, columnarFromRows(want)) {
				t.Fatalf("orders=%d: columnar join differs from generic result, err=%v", size, err)
			}
		}
	}
}

func TestRankedJoinAggregateRightTextGroups(t *testing.T) {
	db := setupJoinAggTables(t)
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, `INSERT INTO custs VALUES (3, NULL), (3, NULL), (4, ''), (5, 'alice'), (99, 'unmatched')`)
	orders, err := db.Get("default", "orders")
	if err != nil {
		t.Fatal(err)
	}
	orders.Rows = nil
	for i := range 600 {
		key := [5]int{4, 2, 3, 5, 1}[i%5]
		amount := [3]float64{1e16, -1e16, 1}[i%3]
		orders.Rows = append(orders.Rows, []any{i, key, amount})
	}
	const query = `SELECT c.name AS label, COUNT(*) AS n, SUM(o.amount) AS total, AVG(o.amount) AS mean
		FROM orders AS o JOIN custs AS c ON c.id = o.cust_id
		GROUP BY c.name ORDER BY n DESC LIMIT 3 OFFSET 1`
	stmt := mustParse(query).(*Select)
	env := ExecEnv{ctx: t.Context(), tenant: "default", db: db}
	check := func() *simpleJoinRightIndex {
		t.Helper()
		got, err := Execute(t.Context(), db, "default", stmt)
		if err != nil {
			t.Fatal(err)
		}
		generic := execSQL(t, db, strings.Replace(query, "GROUP BY", "WHERE 1=1 GROUP BY", 1))
		if !reflect.DeepEqual(got, generic) {
			t.Fatalf("indexed right groups = %#v, want %#v", got, generic)
		}
		plan, eligible, err := buildSimpleJoinAggregatePlan(env, stmt)
		if err != nil || !eligible {
			t.Fatalf("join plan eligible=%t, err=%v", eligible, err)
		}
		index, err := plan.join.rightRowsByKey(t.Context())
		if err != nil || index.groupSlots == nil {
			t.Fatalf("right group lookup = %#v, err=%v", index, err)
		}
		return index
	}
	first := check()
	if warm := check(); warm != first {
		t.Fatal("warm execution rebuilt its group lookup")
	}
	execSQL(t, db, `UPDATE custs SET name = 'bob' WHERE id = 5`)
	updated := check()
	if updated == first {
		t.Fatal("right UPDATE reused its old group lookup")
	}
	execSQL(t, db, `INSERT INTO custs VALUES (4, 'new')`)
	if appended := check(); appended == updated {
		t.Fatal("right INSERT reused its old group lookup")
	}
}

func TestRankedJoinAggregateLastRightTextSlot(t *testing.T) {
	db := setupJoinAggTables(t)
	t.Cleanup(func() { _ = db.Close() })
	orders, err := db.Get("default", "orders")
	if err != nil {
		t.Fatal(err)
	}
	custs, err := db.Get("default", "custs")
	if err != nil {
		t.Fatal(err)
	}
	orders.Rows, custs.Rows = nil, nil
	for i := range maxRightJoinTextRows {
		custs.Rows = append(custs.Rows, []any{i, strconv.Itoa(i)})
	}
	// Encounter groups in the reverse of their indexed order, with equal counts.
	for i := range 3 * maxRightJoinTextRows {
		key := maxRightJoinTextRows - 1 - i%maxRightJoinTextRows
		orders.Rows = append(orders.Rows, []any{i, key, 1.0})
	}
	const query = `SELECT c.name AS label, COUNT(*) AS n FROM orders AS o JOIN custs AS c
		ON o.cust_id = c.id GROUP BY c.name ORDER BY n LIMIT 1 OFFSET 255`
	env := ExecEnv{ctx: t.Context(), tenant: "default", db: db}
	page, used, err := executeSimpleJoinAggregateFastPath(env, mustParse(query).(*Select), nil)
	if err != nil || !used {
		t.Fatalf("ranked join page handled=%t, err=%v", used, err)
	}
	generic := execSQL(t, db, strings.Replace(query, "GROUP BY", "WHERE 1=1 GROUP BY", 1))
	if !reflect.DeepEqual(page, generic) || len(page.Rows) != 1 || page.Rows[0]["label"] != "0" {
		t.Fatalf("last text group page = %#v, generic = %#v", page, generic)
	}
}

func TestRightJoinTextGroupSlots(t *testing.T) {
	slots := rightJoinTextGroupSlots([][]any{{"x"}, {nil}, {"x"}, {""}, {nil}}, 0)
	if !reflect.DeepEqual(slots, []uint8{0, 1, 0, 2, 1}) {
		t.Fatalf("text, NULL and empty text slots = %v", slots)
	}
	if slots := rightJoinTextGroupSlots([][]any{{"x"}, {1}}, 0); slots != nil {
		t.Fatalf("mixed group representation got slots = %v", slots)
	}
	rows := make([][]any, 256)
	for i := range rows {
		rows[i] = []any{strconv.Itoa(i)}
	}
	slots = rightJoinTextGroupSlots(rows, 0)
	if len(slots) != len(rows) || slots[len(rows)-1] != 255 {
		t.Fatalf("last byte slot missing from %v", slots)
	}
	if slots := rightJoinTextGroupSlots(append(rows, []any{"overflow"}), 0); slots != nil {
		t.Fatalf("oversized dimension got slots = %v", slots)
	}
}

func TestJoinAggregateFastPathCachesPlanForRepeatedStatement(t *testing.T) {
	db := setupJoinAggTables(t)
	stmt := mustParse(`
		SELECT c.name, COUNT(*) AS n
		FROM orders o JOIN custs c ON o.cust_id = c.id
		GROUP BY c.name
	`).(*Select)
	env := ExecEnv{ctx: context.Background(), tenant: "default", db: db}

	first, ok, err := buildSimpleJoinAggregatePlan(env, stmt)
	if err != nil || !ok {
		t.Fatalf("first join aggregate plan = %#v, ok=%v, err=%v", first, ok, err)
	}
	second, ok, err := buildSimpleJoinAggregatePlan(env, stmt)
	if err != nil || !ok {
		t.Fatalf("second join aggregate plan = %#v, ok=%v, err=%v", second, ok, err)
	}
	if first != second {
		t.Fatal("repeated statement did not reuse its join aggregate plan")
	}

	rs, err := Execute(context.Background(), db, "default", stmt)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 2 {
		t.Fatalf("cached join aggregate result = %#v, want two groups", rs)
	}
}

func TestJoinAggregateFastPathCountSumAvgMinMax(t *testing.T) {
	db := setupJoinAggTables(t)
	rs := execSQL(t, db, `
		SELECT o.cust_id AS cust_id, COUNT(*) AS n, SUM(o.amount) AS total, AVG(o.amount) AS avg_amt,
		       MIN(o.amount) AS min_amt, MAX(o.amount) AS max_amt
		FROM orders o JOIN custs c ON o.cust_id = c.id
		GROUP BY o.cust_id
	`)
	if len(rs.Rows) != 2 {
		t.Fatalf("rows = %#v, want 2 groups", rs.Rows)
	}
	byCust := rowsByKey(rs.Rows, "cust_id")

	row1, ok := byCust[1]
	if !ok {
		t.Fatalf("missing group cust_id=1 in %#v", rs.Rows)
	}
	expectInt(t, row1["n"], 2, "cust 1 count")
	expectFloat(t, row1["total"], 30.0, 1e-9, "cust 1 total")
	expectFloat(t, row1["avg_amt"], 15.0, 1e-9, "cust 1 avg")
	expectFloat(t, row1["min_amt"], 10.0, 1e-9, "cust 1 min")
	expectFloat(t, row1["max_amt"], 20.0, 1e-9, "cust 1 max")

	row2, ok := byCust[2]
	if !ok {
		t.Fatalf("missing group cust_id=2 in %#v", rs.Rows)
	}
	expectInt(t, row2["n"], 1, "cust 2 count")
	expectFloat(t, row2["total"], 5.0, 1e-9, "cust 2 total")
}

// TestJoinAggregateFastPathGroupByRightColumn exercises the "group key is a
// column from the right table" half of the narrow shape (left column is
// covered by TestJoinAggregateFastPathCountSumAvgMinMax).
func TestJoinAggregateFastPathGroupByRightColumn(t *testing.T) {
	db := setupJoinAggTables(t)
	rs := execSQL(t, db, `
		SELECT c.name AS name, COUNT(*) AS n, SUM(o.amount) AS total,
		       SUM(o.amount + c.id) AS adjusted
		FROM orders o JOIN custs c ON o.cust_id = c.id
		GROUP BY c.name
	`)
	if len(rs.Rows) != 2 {
		t.Fatalf("rows = %#v, want 2 groups", rs.Rows)
	}
	byName := rowsByKey(rs.Rows, "name")
	alice, ok := byName["alice"]
	if !ok {
		t.Fatalf("missing alice group in %#v", rs.Rows)
	}
	expectInt(t, alice["n"], 2, "alice count")
	expectFloat(t, alice["total"], 30.0, 1e-9, "alice total")
	expectFloat(t, alice["adjusted"], 32.0, 1e-9, "alice adjusted total")

	bob, ok := byName["bob"]
	if !ok {
		t.Fatalf("missing bob group in %#v", rs.Rows)
	}
	expectInt(t, bob["n"], 1, "bob count")
	expectFloat(t, bob["total"], 5.0, 1e-9, "bob total")
	expectFloat(t, bob["adjusted"], 7.0, 1e-9, "bob adjusted total")
}

// TestJoinAggregateFastPathWherePushdown confirms the WHERE clause continues
// to filter joined rows before grouping, exactly as the generic path would.
func TestJoinAggregateFastPathWherePushdown(t *testing.T) {
	db := setupJoinAggTables(t)
	rs := execSQL(t, db, `
		SELECT o.cust_id AS cust_id, COUNT(*) AS n
		FROM orders o JOIN custs c ON o.cust_id = c.id
		WHERE o.amount >= 10
		GROUP BY o.cust_id
	`)
	byCust := rowsByKey(rs.Rows, "cust_id")
	if len(rs.Rows) != 1 {
		t.Fatalf("rows = %#v, want exactly cust_id=1 (amount>=10 excludes cust 2's only order)", rs.Rows)
	}
	expectInt(t, byCust[1]["n"], 2, "cust 1 count after filter")
}

// TestJoinAggregateFastPathNullJoinKeyNeverMatches is a regression test for a
// pre-change discrepancy this new fast path must NOT reproduce: the
// generic hash-join (HashJoinOptimizer.processHashJoin / getJoinKey in
// optimizations.go) never matches a NULL join key against another NULL join
// key ("if key != nil" skips both build and probe for NULL), so
// "SELECT l.id, COUNT(*) FROM l JOIN r ON l.id = r.id GROUP BY l.id" with
// NULL ids on both sides -- which, before this fast path existed, always ran
// through that generic path since GROUP BY disqualified the plain join fast
// path -- produces no group for the NULL rows. This fast path must match
// that, not the plain join fast path's own (separate, pre-existing, and out
// of scope here) comparableKeyPart map lookup, which treats two NULL keys as
// equal to each other.
func TestJoinAggregateFastPathNullJoinKeyNeverMatches(t *testing.T) {
	db := storage.NewDB()
	execSQL(t, db, `CREATE TABLE l (id INT, val TEXT)`)
	execSQL(t, db, `CREATE TABLE r (id INT, extra TEXT)`)
	execSQL(t, db, `INSERT INTO l VALUES (1, 'a')`)
	execSQL(t, db, `INSERT INTO l VALUES (NULL, 'b')`)
	execSQL(t, db, `INSERT INTO r VALUES (1, 'x')`)
	execSQL(t, db, `INSERT INTO r VALUES (NULL, 'y')`)

	rs := execSQL(t, db, `SELECT l.id AS id, COUNT(*) AS n FROM l JOIN r ON l.id = r.id GROUP BY l.id`)
	if len(rs.Rows) != 1 {
		t.Fatalf("rows = %#v, want exactly one group (NULL id must never match NULL id)", rs.Rows)
	}
	expectInt(t, rs.Rows[0]["id"], 1, "only surviving group's id")
	expectInt(t, rs.Rows[0]["n"], 1, "only surviving group's count")
}

// TestJoinAggregateFastPathGroupsNullValuesTogether confirms that once a
// NULL *group* value (as opposed to a NULL *join key*, covered above) is
// produced by a real join match, every row sharing that NULL group value
// still collapses into a single group.
func TestJoinAggregateFastPathGroupsNullValuesTogether(t *testing.T) {
	db := storage.NewDB()
	execSQL(t, db, `CREATE TABLE l (id INT, tag TEXT)`)
	execSQL(t, db, `CREATE TABLE r (id INT)`)
	execSQL(t, db, `INSERT INTO l VALUES (1, NULL)`)
	execSQL(t, db, `INSERT INTO l VALUES (1, NULL)`)
	execSQL(t, db, `INSERT INTO l VALUES (1, 'x')`)
	execSQL(t, db, `INSERT INTO r VALUES (1)`)

	rs := execSQL(t, db, `SELECT l.tag AS tag, COUNT(*) AS n, MIN(l.tag) AS first_tag FROM l JOIN r ON l.id = r.id GROUP BY l.tag`)
	if len(rs.Rows) != 2 {
		t.Fatalf("rows = %#v, want 2 groups (NULL tag and 'x' tag)", rs.Rows)
	}
	byTag := rowsByKey(rs.Rows, "tag")
	expectInt(t, byTag["x"]["n"], 1, "'x' group count")
	nullRow, ok := byTag[nil]
	if !ok {
		t.Fatalf("missing NULL tag group in %#v", rs.Rows)
	}
	expectInt(t, nullRow["n"], 2, "NULL group count")
	if nullRow["first_tag"] != nil || byTag["x"]["first_tag"] != "x" {
		t.Fatalf("minimum tag values = %#v, %#v", nullRow["first_tag"], byTag["x"]["first_tag"])
	}
}

// Unordered composite groups and HAVING still use the general executor.
func TestJoinAggregateShapesStillFallThroughToGenericPath(t *testing.T) {
	db := setupJoinAggTables(t)
	execSQL(t, db, `INSERT INTO orders VALUES (103, 2, 7.0)`)

	twoColGroupBySQL := `
		SELECT o.cust_id AS cust_id, c.name AS name, COUNT(*) AS n, SUM(o.amount) AS total
		FROM orders o JOIN custs c ON o.cust_id = c.id
		GROUP BY o.cust_id, c.name
	`
	env := ExecEnv{ctx: context.Background(), tenant: "default", db: db}
	stmt := mustParse(twoColGroupBySQL).(*Select)
	if _, ok, err := buildSimpleJoinAggregatePlan(env, stmt); err != nil || ok {
		t.Fatalf("unordered two-column GROUP BY: handled=%v err=%v", ok, err)
	}

	rs := execSQL(t, db, twoColGroupBySQL)
	if len(rs.Rows) != 2 {
		t.Fatalf("rows = %#v, want 2 groups", rs.Rows)
	}
	byCust := rowsByKey(rs.Rows, "cust_id")
	expectInt(t, byCust[1]["n"], 2, "cust 1 count")
	expectFloat(t, byCust[1]["total"], 30.0, 1e-9, "cust 1 total")
	expectInt(t, byCust[2]["n"], 2, "cust 2 count")
	expectFloat(t, byCust[2]["total"], 12.0, 1e-9, "cust 2 total")

	// HAVING with a join also stays on the generic path; confirm it still
	// filters correctly.
	rs2 := execSQL(t, db, `
		SELECT o.cust_id AS cust_id, COUNT(*) AS n
		FROM orders o JOIN custs c ON o.cust_id = c.id
		GROUP BY o.cust_id
		HAVING COUNT(*) > 1
	`)
	if len(rs2.Rows) != 2 {
		t.Fatalf("rows = %#v, want both groups (each now has >1 order after the extra INSERT above)", rs2.Rows)
	}
	byCustHaving := rowsByKey(rs2.Rows, "cust_id")
	expectInt(t, byCustHaving[1]["n"], 2, "having-filtered cust 1 count")
	expectInt(t, byCustHaving[2]["n"], 2, "having-filtered cust 2 count")
}

// TestJoinAggregateFastPathOutputColumnOrder confirms output column order
// follows the SELECT list, matching the generic path's behavior.
func TestJoinAggregateFastPathOutputColumnOrder(t *testing.T) {
	db := setupJoinAggTables(t)
	rs := execSQL(t, db, `
		SELECT SUM(o.amount) AS total, o.cust_id, COUNT(*) AS n
		FROM orders o JOIN custs c ON o.cust_id = c.id
		GROUP BY o.cust_id
	`)
	want := []string{"total", "o.cust_id", "n"}
	if len(rs.Cols) != len(want) {
		t.Fatalf("cols = %#v, want %#v", rs.Cols, want)
	}
	for i, c := range want {
		if rs.Cols[i] != c {
			t.Fatalf("cols[%d] = %q, want %q (cols=%#v)", i, rs.Cols[i], c, rs.Cols)
		}
	}
}
