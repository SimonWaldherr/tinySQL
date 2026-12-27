package tinysql

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

func TestBuilderSelectVariantsToSQL(t *testing.T) {
	stmt := Select(Col("u.id"), Upper(Col("u.name"))).
		FromAs("users", "u").
		JoinAs("departments", "d", Eq(Col("u.dept_id"), Col("d.id"))).
		LeftJoinAs("profiles", "p", Eq(Col("u.id"), Col("p.user_id"))).
		Where(And(Gt(Col("u.age"), Val(18)), IsNotNull(Col("u.email")))).
		GroupBy("u.id").
		GroupByExpr(Lower(Col("d.name"))).
		Having(Ge(CountStar(), Val(1))).
		OrderBy("u.id").
		OrderByDesc("u.created_at").
		Limit(10).
		Offset(5).
		Build()

	want := "SELECT u.id, UPPER(u.name) FROM users AS u INNER JOIN departments AS d ON (u.dept_id = d.id) LEFT JOIN profiles AS p ON (u.id = p.user_id) WHERE ((u.age > 18) AND (u.email IS NOT NULL)) GROUP BY u.id, LOWER(d.name) HAVING (COUNT(*) >= 1) ORDER BY u.id, u.created_at DESC LIMIT 10 OFFSET 5"
	if got := ToSQL(stmt); got != want {
		t.Fatalf("ToSQL mismatch:\ngot:  %s\nwant: %s", got, want)
	}

	distinct := SelectDistinct(Col("name")).From("users").Build()
	if got := ToSQL(distinct); got != "SELECT DISTINCT name FROM users" {
		t.Fatalf("distinct SQL = %q", got)
	}

	star := SelectStar().From("users").LeftJoin("teams", Eq(Col("users.team_id"), Col("teams.id"))).Build()
	if got := ToSQL(star); got != "SELECT * FROM users LEFT JOIN teams ON (users.team_id = teams.id)" {
		t.Fatalf("star SQL = %q", got)
	}

	inner := Select(Col("users.id")).From("users").Join("teams", Eq(Col("users.team_id"), Col("teams.id"))).Build()
	if got := ToSQL(inner); got != "SELECT users.id FROM users INNER JOIN teams ON (users.team_id = teams.id)" {
		t.Fatalf("inner join SQL = %q", got)
	}
}

func TestBuilderCTEAndStatementRendering(t *testing.T) {
	cte := With(WithQuery{
		Name:  "ranked",
		Query: Select(Col("id"), Col("score")).From("scores").Where(Gt(Col("score"), Val(100))),
	})
	cte.projs = []engine.SelectItem{{Expr: Col("id").Build()}}
	cte.from = &engine.FromItem{Table: "ranked"}

	if got, want := ToSQL(cte.Build()), "WITH ranked AS (SELECT id, score FROM scores WHERE (score > 100)) SELECT id FROM ranked"; got != want {
		t.Fatalf("CTE SQL = %q, want %q", got, want)
	}

	insert := InsertInto("users").
		Columns("id", "name", "active").
		Values(Val(1), Val("Ada"), Val(true)).
		Values(Val(2), Null(), Val(false)).
		Build()
	if got, want := ToSQL(insert), "INSERT INTO users (id, name, active) VALUES (1, 'Ada', TRUE), (2, NULL, FALSE)"; got != want {
		t.Fatalf("insert SQL = %q, want %q", got, want)
	}

	update := Update("users").Set("name", Trim(Col("name"))).Where(Ne(Col("id"), Val(0))).Build()
	if got, want := ToSQL(update), "UPDATE users SET name = TRIM(name) WHERE (id <> 0)"; got != want {
		t.Fatalf("update SQL = %q, want %q", got, want)
	}

	deleteStmt := DeleteFrom("users").Where(Le(Col("age"), Val(12))).Build()
	if got, want := ToSQL(deleteStmt), "DELETE FROM users WHERE (age <= 12)"; got != want {
		t.Fatalf("delete SQL = %q, want %q", got, want)
	}

	create := NewTableBuilder("events").
		Temp().
		Int("id").
		Text("name").
		Bool("active").
		Float("score").
		Timestamp("created_at").
		JSON("payload").
		Build()
	if got, want := ToSQL(create), "CREATE TEMP TABLE events (id INT, name TEXT, active BOOL, score FLOAT64, created_at TIMESTAMP, payload JSON)"; got != want {
		t.Fatalf("create SQL = %q, want %q", got, want)
	}

	if got := ToSQL(&engine.DropTable{Name: "events"}); got != "DROP TABLE events" {
		t.Fatalf("drop SQL = %q", got)
	}
	if got := ToSQL(nil); got != "UNKNOWN STATEMENT" {
		t.Fatalf("unknown SQL = %q", got)
	}
}

func TestBuilderExpressionsToSQL(t *testing.T) {
	tests := []struct {
		name string
		expr ExprBuilder
		want string
	}{
		{"and empty", And(), "TRUE"},
		{"and single", And(Eq(Col("a"), Val(1))), "(a = 1)"},
		{"or empty", Or(), "FALSE"},
		{"or single", Or(Eq(Col("a"), Val(1))), "(a = 1)"},
		{"or multi", Or(Eq(Col("a"), Val(1)), Lt(Col("b"), Val(2)), Eq(Col("c"), Val(3))), "(((a = 1) OR (b < 2)) OR (c = 3))"},
		{"not", Not(Eq(Col("a"), Val(1))), "NOT ((a = 1))"},
		{"is null", IsNull(Col("a")), "(a IS NULL)"},
		{"arithmetic", Div(Mul(Sub(Add(Col("a"), Val(2)), Val(3)), Val(4)), Val(5)), "((((a + 2) - 3) * 4) / 5)"},
		{"aggregates", Coalesce(Count(Col("id")), Sum(Col("score")), Avg(Col("score")), Min(Col("score")), Max(Col("score"))), "COALESCE(COUNT(id), SUM(score), AVG(score), MIN(score), MAX(score))"},
		{"strings", Concat(Lower(Col("first")), Val(" "), Upper(Col("last"))), "CONCAT(LOWER(first), ' ', UPPER(last))"},
		{"hashes", Coalesce(MD5(Col("a")), SHA1(Col("b")), SHA256(Col("c")), SHA512(Col("d"))), "COALESCE(MD5(a), SHA1(b), SHA256(c), SHA512(d))"},
		{"literal nil", Null(), "NULL"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := exprToSQL(tc.expr.Build()); got != tc.want {
				t.Fatalf("exprToSQL = %q, want %q", got, tc.want)
			}
		})
	}

	if got := exprToSQL(nil); got != "NULL" {
		t.Fatalf("nil expr = %q", got)
	}
	if got := exprToSQL(struct{ engine.Expr }{}); got != "?" {
		t.Fatalf("unknown expr = %q", got)
	}
}

func TestBuilderExistsPredicates(t *testing.T) {
	existsQuery := SelectStar().From("tags")
	stmt := Select(Col("name")).From("items").Where(Exists(existsQuery)).Build()
	if got, want := ToSQL(stmt), "SELECT name FROM items WHERE EXISTS (SELECT * FROM tags)"; got != want {
		t.Fatalf("EXISTS SQL = %q, want %q", got, want)
	}
	notExistsStmt := SelectStar().From("items").Where(NotExists(existsQuery)).Build()
	if got, want := ToSQL(notExistsStmt), "SELECT * FROM items WHERE NOT (EXISTS (SELECT * FROM tags))"; got != want {
		t.Fatalf("NOT EXISTS SQL = %q, want %q", got, want)
	}

	db := NewDB()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE items (id INT, name TEXT)",
		"CREATE TABLE tags (item_id INT)",
		"INSERT INTO items VALUES (1, 'Ada'), (2, 'Linus')",
		"INSERT INTO tags VALUES (1)",
	} {
		parsed, err := ParseSQL(sql)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Execute(ctx, db, "default", parsed); err != nil {
			t.Fatal(err)
		}
	}
	result, err := Execute(ctx, db, "default", stmt)
	if err != nil {
		t.Fatalf("execute builder EXISTS query: %v", err)
	}
	if len(result.Rows) != 2 {
		t.Fatalf("EXISTS result rows = %d, want 2", len(result.Rows))
	}
}

func TestTableBuilderCreate(t *testing.T) {
	db := NewDB()
	if err := NewTableBuilder("builder_users").Int("id").Text("name").Create(db, "tenant"); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	table, err := db.Get("tenant", "builder_users")
	if err != nil {
		t.Fatalf("created table missing: %v", err)
	}
	if table.Name != "builder_users" || len(table.Cols) != 2 {
		t.Fatalf("unexpected table: %#v", table)
	}
}

func TestBuilderRightJoinRendering(t *testing.T) {
	stmt := &engine.Select{
		Projs: []engine.SelectItem{{Expr: Col("id").Build()}},
		From:  engine.FromItem{Table: "users"},
		Joins: []engine.JoinClause{{
			Type:  engine.JoinRight,
			Right: engine.FromItem{Table: "audits"},
			On:    Eq(Col("users.id"), Col("audits.user_id")).Build(),
		}},
	}

	if got := ToSQL(stmt); !strings.Contains(got, " RIGHT JOIN audits ON ") {
		t.Fatalf("right join not rendered: %q", got)
	}
}

func TestBuilderUpdateRenderingIsDeterministic(t *testing.T) {
	stmt := Update("users").
		Set("name", Val("Ada")).
		Set("age", Add(Col("age"), Val(1))).
		Where(Eq(Col("id"), Val(1))).
		Build()

	want := "UPDATE users SET age = (age + 1), name = 'Ada' WHERE (id = 1)"
	for i := 0; i < 50; i++ {
		if got := ToSQL(stmt); got != want {
			t.Fatalf("ToSQL run %d = %q, want %q", i, got, want)
		}
	}
}

// --- Literal generation ---

func TestBuilderLiteralGenerationCompatibility(t *testing.T) {
	values := []any{nil, "", "O'Reilly''", "a\x00b\n漢字", true, false, int(-1000), int64(math.MinInt64), float32(1.2345), math.MaxFloat64, math.SmallestNonzeroFloat64, math.Copysign(0, -1), time.Date(2026, 9, 8, 12, 34, 56, 123456789, time.FixedZone("offset", 9000)), uint64(math.MaxUint64)}
	for _, n := range []int{0, 1, 255, 256, 257, 512, 513, 4096} {
		values = append(values, bytes.Repeat([]byte{0xff}, n))
	}
	for _, value := range values {
		// Reference the former formatting contract, independently of the streamed writer.
		want := fmt.Sprintf("%v", value)
		switch x := value.(type) {
		case nil:
			want = "NULL"
		case string:
			want = "'" + strings.ReplaceAll(x, "'", "''") + "'"
		case []byte:
			want = "X'" + hex.EncodeToString(x) + "'"
		case time.Time:
			want = "'" + x.Format(time.RFC3339Nano) + "'"
		case bool:
			if x {
				want = "TRUE"
			} else {
				want = "FALSE"
			}
		case float32:
			want = strconv.FormatFloat(float64(x), 'f', -1, 32)
		case float64:
			want = strconv.FormatFloat(x, 'f', -1, 64)
		}
		if got := literalToSQL(value); got != want {
			t.Fatalf("%T literal mismatch: got %q want %q", value, got, want)
		}
		query := ToSQL(Select(Val(value)).Build())
		if query != "SELECT "+want {
			t.Fatalf("%T SELECT mismatch", value)
		}
	}
}

func TestInsertBuilderValueRowsCopiesCells(t *testing.T) {
	rows := [][]any{{2, "second"}, {3, nil}}
	builder := InsertInto("items").Columns("id", "label").
		Values(Val(1), Val("first")).ValueRows(rows...)
	stmt := builder.Build()
	rows[0][0] = 9
	rows[1] = []any{10, "changed"}
	builder.ValueRows([]any{4, "fourth"})
	if got, want := ToSQL(stmt), "INSERT INTO items (id, label) VALUES (1, 'first'), (2, 'second'), (3, NULL)"; got != want {
		t.Fatalf("built statement changed: %q, want %q", got, want)
	}
	if got, want := ToSQL(builder.Build()), "INSERT INTO items (id, label) VALUES (1, 'first'), (2, 'second'), (3, NULL), (4, 'fourth')"; got != want {
		t.Fatalf("extended statement = %q, want %q", got, want)
	}
}

func TestGeneratedInsertRoundTrip(t *testing.T) {
	db := NewDB()
	defer db.Close()
	payload := bytes.Repeat([]byte{0, 1, 0xfe, 0xff}, 200)
	sql := ToSQL(InsertInto("generated").Columns("id", "label", "payload").
		Values(Val(1000), Val("O'Reilly\n漢字"), Val(payload)).
		Values(Val(1001), Val("''"), Val([]byte{})).Build())
	for _, query := range []string{"CREATE TABLE generated (id INT, label TEXT, payload BLOB)", sql} {
		stmt, err := ParseSQL(query)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Execute(t.Context(), db, "default", stmt); err != nil {
			t.Fatal(err)
		}
	}
	table, err := db.Get("default", "generated")
	if err != nil {
		t.Fatal(err)
	}
	if len(table.Rows) != 2 || table.Rows[0][1] != "O'Reilly\n漢字" || !bytes.Equal(table.Rows[0][2].([]byte), payload) {
		t.Fatal(table.Rows)
	}
}

// ToSQL must not drop an ON CONFLICT clause: the rendered text has to parse
// back to the same conflict target, assignments and WHERE filter.
func TestBuilderInsertToSQLKeepsOnConflictClause(t *testing.T) {
	for _, sql := range []string{
		`INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET name = excluded.name, hits = users.hits + 1 WHERE users.hits < 10`,
		`INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT DO NOTHING`,
		`INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO NOTHING ON CONFLICT (name) DO UPDATE SET hits = users.hits + 1 ON CONFLICT DO NOTHING`,
	} {
		stmt, err := engine.NewParser(sql).ParseStatement()
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		rendered := ToSQL(stmt)
		again, err := engine.NewParser(rendered).ParseStatement()
		if err != nil {
			t.Fatalf("re-parse of %q (rendered %q): %v", sql, rendered, err)
		}
		want := stmt.(*engine.Insert)
		got := again.(*engine.Insert)
		if !reflect.DeepEqual(got.OnConflict, want.OnConflict) || got.OnConflictDoNothing != want.OnConflictDoNothing {
			t.Fatalf("ON CONFLICT lost in %q:\nrendered: %s\ngot  %#v\nwant %#v", sql, rendered, got.OnConflict, want.OnConflict)
		}
	}
}

func TestCachedInsertToSQLRoundTrip(t *testing.T) {
	for _, sql := range []string{
		`INSERT CACHED INTO "Pending ""Batch""" ("item id") VALUES (1), (2)`,
		`WITH source AS (SELECT 7 AS id) INSERT CACHED INTO pending (id) SELECT id FROM source WHERE id = 7`,
		`INSERT CACHED INTO pending VALUES (1) RETURNING id`,
		`FLUSH INSERTS INTO "INTO"`,
		`DISCARD INSERTS FROM "FROM"`,
	} {
		want, err := ParseSQL(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		rendered := ToSQL(want)
		got, err := ParseSQL(rendered)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("round-trip %q through %q = %#v, %v; want %#v", sql, rendered, got, err, want)
		}
	}
}

func TestCastToSQLRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"SELECT TRY_CAST(input AS INT) FROM items AS i",
		"SELECT TRY_CAST('é🙂z' AS VARCHAR(2))",
		"SELECT CAST('*' AS TEXT)",
		`SELECT CAST(input AS "VARCHAR(2)") FROM items AS i`,
		"SELECT COUNT(*), COUNT('*'), OCTET_LENGTH(REPLACE(input, '*', '')) FROM items AS i",
		`SELECT TRY_CAST(input AS "TYPE) FROM OTHER") FROM items AS i`,
	} {
		stmt, err := ParseSQL(sql)
		if err != nil {
			t.Fatal(err)
		}
		got := ToSQL(stmt)
		if got != sql {
			t.Errorf("rendered %q, want %q", got, sql)
		}
		if _, err := ParseSQL(got); err != nil {
			t.Errorf("reparse %q: %v", got, err)
		}
	}
}
