package engine

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestTextKeyListRebindAndInvalidation(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
	executeIndexSQL(t, db, "CREATE VIRTUAL TABLE kv USING keyvalue")
	executeIndexSQL(t, db, "INSERT INTO kv VALUES ('z', NULL), ('A', X'01'), ('a', X'02'), ('q', X'03')")
	table, err := db.Get("default", "kv")
	if err != nil {
		t.Fatal(err)
	}
	getConstraintIndex(table, 0)
	stmt := mustParse("SELECT k.key AS item FROM kv k WHERE k.key IN ('z','a','z',NULL)").(*Select)
	items := stmt.Where.(*InExpr).Values
	check := func(covered bool, want ...string) {
		t.Helper()
		plan, ok, err := buildSimpleSelectPlan(env, stmt)
		if err != nil || !ok || plan.rowIDs == nil || plan.filterFullyCovered != covered {
			t.Fatalf("plan: %+v, %v", plan, err)
		}
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, row := range rs.Rows {
			got = append(got, row["item"].(string))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	check(true, "z", "a")
	// Drop only the hash and reuse the same statement with the persisted index.
	invalidateConstraintIndexes(table)
	check(false, "z", "a")
	getConstraintIndex(table, 0)
	for _, item := range items {
		item.(*Literal).Parameter = true
		item.(*Literal).Val = nil
	}
	check(true)
	items[1].(*Literal).Val = "A"
	items[2].(*Literal).Val = "b"
	check(true, "A")
	executeIndexSQL(t, db, "UPDATE kv SET key='b' WHERE key='q'")
	check(true, "A", "b")
	executeIndexSQL(t, db, "DELETE FROM kv WHERE key='A'")
	getConstraintIndex(table, 0)
	check(true, "b")
	items[1].(*Literal).Val = 17
	check(false, "b")
	items[1].(*Literal).Val = "missing"
	check(true, "b")
	if rs := executeIndexSQL(t, db, "SELECT key FROM kv WHERE key NOT IN ('z',NULL)"); len(rs.Rows) != 0 {
		t.Fatal(rs.Rows)
	}
}

func TestStrictDocumentDecoder(t *testing.T) {
	column := storage.Column{Type: storage.JsonType, StrictJSON: true}
	for _, text := range []string{
		`{}`, `[]`, " \n [1e-4,-0,1.25,{},[true,false,null]]\t",
		`{"name":"old","name":"new","v":9007199254740993}`,
		`{"escaped":"\u00df","text":"München"}`,
		strings.Repeat("[", 70) + strings.Repeat("]", 70),
		`[1,]`, `{"a":1} []`, `{"x":1e999}`, `null`, `"s"`, `true`, `4`, "",
	} {
		var want any
		err := json.Unmarshal([]byte(text), &want)
		_, object := want.(map[string]any)
		_, array := want.([]any)
		valid := err == nil && (object || array)
		for _, input := range []any{text, []byte(text)} {
			got, err := coerceColumnValue(input, column)
			if buf, ok := input.([]byte); ok {
				clear(buf)
			}
			if valid != (err == nil) || valid && !reflect.DeepEqual(got, want) {
				t.Fatalf("%q: got %#v / %v, want %#v (valid=%v)", text, got, err, want, valid)
			}
		}
	}
}

func TestDocumentFieldDecoder(t *testing.T) {
	deep := strings.Repeat("[", 70) + strings.Repeat("]", 70)
	for _, text := range []string{
		`{}`, `[]`, `{"v":[{},{"a":1.5,"b":true}],"x":[false,null,"ignored"]}`,
		`{"v":1,"v":[3],"v":{"a":"last"}}`, `{"v":{"a":1},"v":null}`,
		`[false,{"a":"value"},42]`, `{"v":[{"a":-0.123e3}]}`, `{"v":{"a":"escaped\n"}}`,
		" \n { \"v\" : [ 0, { \"a\" : \"ok\" } ] }\t", deep,
		`{"v":"ok","bad":[1,]}`, `{"v":1,}`, `{"v":1,"bad":01}`, `{"v":"ok","bad":1e999}`, `{"v":false}true`, `{"v":[}`, `[[`,
	} {
		var doc any
		err := json.Unmarshal([]byte(text), &doc)
		for _, path := range []string{"v", "v.a", "v[1].a", "v.1.a", "v[0].a", "1.a", "[1].a", "missing"} {
			s := fastJSON{b: text}
			s.skipSpace()
			got, ok := s.readField(cachedJSONPath(path), 0)
			s.skipSpace()
			if !ok || s.i != len(text) {
				if err == nil && !strings.Contains(text, "\\") && text != deep {
					t.Errorf("unexpected fallback for %s / %s", text, path)
				}
				continue
			}
			if err != nil || !reflect.DeepEqual(got, jsonGet(doc, path)) {
				t.Errorf("%s / %s: got %#v, want %#v, decode error %v", text, path, got, jsonGet(doc, path), err)
			}
		}
	}
}
