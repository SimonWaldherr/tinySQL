//go:build !tinysql_minimal

package engine

import (
	"sync"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestDocumentChecks(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	for expr, want := range map[string]any{
		`JSON_VALID('{"n":1}')`:                             true,
		`JSON_VALID('null')`:                                true,
		`JSON_VALID('{"a":1} tail')`:                        false,
		`JSON_VALID(NULL)`:                                  nil,
		`JSON_EXISTS('{"name":null}', 'name')`:              true,
		`JSON_EXISTS('{"name":null}', 'name.first')`:        false,
		`JSON_EXISTS('{"a":[null]}', 'a[0]')`:               true,
		`JSON_EXISTS('{"a":[null]}', 'a.1')`:                false,
		`JSON_EXISTS('{"a":{"b":1},"a":{}}', 'a.b')`:        false,
		`JSON_EXISTS('{"a":{},"a":{"b":null}}', 'a.b')`:     true,
		`JSON_EXISTS('{"a":[],"b":', 'a')`:                  false,
		`JSON_EXISTS('{"a":[],"b":null}', 'a')`:             true,
		`JSON_EXISTS('{"a":1e999}', 'a')`:                   true,
		`JSON_EXISTS('{"München":"🚉"}', 'München')`:         true,
		`JSON_EXISTS('{"a":1}', NULL)`:                      nil,
		`YAML_VALID('items: [1,2]')`:                        true,
		`YAML_VALID('items: [')`:                            false,
		`YAML_EXISTS('Name: null', 'name')`:                 true,
		`YAML_EXISTS('items: [{id: null}]', 'items[0].id')`: true,
		`YAML_EXISTS('items: [', 'items')`:                  false,
		`YAML_EXISTS('name: null', 'absent')`:               false,
		`TOML_VALID('name="street"')`:                       true,
		`TOML_VALID('name=')`:                               false,
		`TOML_EXISTS('items=[{id=1}]', 'items.0.id')`:       true,
		`TOML_EXISTS('items=[{id=1}]', 'items.0.no')`:       false,
		`TOML_EXISTS('name=', 'name')`:                      false,
		`TOML_EXISTS(NULL, 'name')`:                         nil,
	} {
		rs, err := Execute(t.Context(), db, "default", mustParse("SELECT "+expr+" AS field"))
		if err != nil || len(rs.Rows) != 1 || rs.Rows[0]["field"] != want {
			t.Errorf("%s: got %+v, %v; want %v", expr, rs, err, want)
		}
	}
}

func TestDocumentFieldUTF8(t *testing.T) {
	for text, want := range map[string]string{
		`{"駅":"München 🚊"}`:    "München 🚊",
		`{"駅":"M\u00fcnchen"}`: "München",
		"{\"駅\":\"\xff\"}":     "�",
	} {
		if got := jsonGet(text, "駅"); got != want {
			t.Errorf("%q: got %v, want %q", text, got, want)
		}
	}
}

func TestDocumentProjectionBinding(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	table := storage.NewTable("docs", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	const doc = "place: {city: München, country: DE}"
	table.Rows = [][]any{{doc}, {doc}, {"place: {city: Wien, country: AT}"}, {nil}}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	stmt := mustParse("SELECT YAML_GET(body, 'place.city') AS field, YAML_EXISTS(body, 'place') AS present, YAML_VALID(body) AS valid FROM docs").(*Select)
	key := stmt.Projs[0].Expr.(*FuncCall).Args[1].(*Literal)
	key.Parameter = true
	check := func(first, last any) {
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || len(rs.Rows) != 4 || rs.Rows[0]["field"] != first || rs.Rows[2]["field"] != last ||
			rs.Rows[0]["present"] != true || rs.Rows[2]["valid"] != true || rs.Rows[3]["valid"] != nil || rs.Rows[3]["field"] != nil {
			t.Errorf("projection %v: got %+v, %v", key.Val, rs, err)
		}
	}
	check("München", "Wien")
	key.BindValue(nil, false)
	check(nil, nil)
	key.BindValue("place.country", false)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { check("DE", "AT") })
	}
	wg.Wait()

	key.BindValue("place", false)
	rs, err := Execute(t.Context(), db, "default", stmt)
	if err != nil {
		t.Fatal(err)
	}
	rs.Rows[0]["field"].(map[string]any)["city"] = "changed"
	if rs.Rows[1]["field"].(map[string]any)["city"] != "München" {
		t.Fatal("duplicate records shared a mutable result")
	}
}
