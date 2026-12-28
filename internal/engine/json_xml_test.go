package engine

import (
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestBSONPath(t *testing.T) {
	binary := bson.NewBinary(0x80, []byte{0, 255})
	items := make([]any, 128)
	items[127] = map[string]any{"payload": binary}
	data, err := bson.Encode(nil, []string{"items", "01"}, []any{items, "key"})
	if err != nil {
		t.Fatal(err)
	}
	doc := bson.Value{Type: 3, Raw: string(data)}
	for path, want := range map[string]any{
		"items[127].payload":   binary,
		"items.0127.payload":   binary,
		"items[127].absent":    nil,
		"items[127].payload.x": nil,
		"items[0]":             nil,
		"items[128]":           nil,
		"items.bad":            nil,
		"01":                   "key",
	} {
		if got := jsonGet(doc, path); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %#v, want %#v", path, got, want)
		}
	}
}

func TestJSONPathCacheCompatibility(t *testing.T) {
	for _, path := range []string{"", "a", "a.b[0].c", "a.0.c", "[0]", "a..b", "a[bad]", "a[-1]", "a[", ".[]", "a[1].b", strings.Repeat("long.", 1000)} {
		if got, want := cachedJSONPath(path), parseJSONPath(path); !reflect.DeepEqual(got, want) {
			t.Fatalf("%q: %v want %v", path, got, want)
		}
	}
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Go(func() {
			for i := 0; i < 400; i++ {
				path := fmt.Sprintf("items[%d].value", i%4)
				doc := map[string]any{"items": []any{map[string]any{"value": 0}, map[string]any{"value": 1}, map[string]any{"value": 2}, map[string]any{"value": 3}}}
				if got := jsonGet(doc, path); got != i%4 {
					t.Errorf("stale path %s: %v", path, got)
				}
				jsonSet(doc, path, 9)
				if got := jsonGet(doc, path); got != 9 {
					t.Errorf("setter: %v", got)
				}
				cachedJSONPath(fmt.Sprintf("eviction.%d", i))
			}
		})
	}
	wg.Wait()
	jsonPathCache.RLock()
	defer jsonPathCache.RUnlock()
	if len(jsonPathCache.paths) > jsonPathCacheEntries {
		t.Fatal("unbounded cache")
	}
	for path := range jsonPathCache.paths {
		if len(path) > jsonPathCacheMaxBytes {
			t.Fatal("oversized cached path")
		}
	}
}

func TestCompiledJSONPathMatchesRawEvaluator(t *testing.T) {
	columns := map[string]int{"doc": 0}
	plan := &simpleSelectPlan{colIndex: columns}
	document := map[string]any{"items": []any{map[string]any{"v": "a"}, map[string]any{"v": "b"}}}
	for _, sql := range []string{
		"JSON_GET(doc, 'items[1].v')", "JSON_EXTRACT(doc, 'items.0.v')",
		"JSON_GET(doc, 'items[bad].v')", "JSON_GET(doc, 'items[9]')", "JSON_GET(doc, '.')", "JSON_GET(1/0, 'v')",
	} {
		expr := mustParse("SELECT " + sql).(*Select).Projs[0].Expr
		bound := compileRawValue(columns, expr)
		if bound == nil {
			t.Fatalf("%s was not bound", sql)
		}
		for _, value := range []any{document, nil, map[string]any(nil), "text", []any{document}} {
			row := []any{value}
			want, wantErr := evalRawExpr(plan, row, expr)
			got, err := bound(row)
			if !reflect.DeepEqual(got, want) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
				t.Fatalf("%s on %#v: got %v / %v, want %v / %v", sql, value, got, err, want, wantErr)
			}
		}
	}

	call := mustParse("SELECT JSON_GET(doc, 'items[0].v')").(*Select).Projs[0].Expr.(*FuncCall)
	path := call.Args[1].(*Literal)
	path.Parameter = true
	bound := compileRawValue(columns, call)
	if bound == nil {
		t.Fatal("parameterized path was not bound")
	}
	row := []any{document}
	for _, key := range []any{"items[0].v", "items[1].v", nil, "missing", 42, "", "items.0.v"} {
		path.BindValue(key, false)
		want, wantErr := evalRawExpr(plan, row, call)
		got, err := bound(row)
		if !reflect.DeepEqual(got, want) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
			t.Fatalf("rebound path %#v: got %v / %v, want %v / %v", key, got, err, want, wantErr)
		}
	}
}

func TestJSONTableOwnedRows(t *testing.T) {
	for _, tc := range []struct {
		input string
		cols  []string
		rows  []Row
	}{
		{`[{"id":1,"name":"a"},{"ID":2,"Nested":{"UP":true}},null,[1,2]]`, []string{"id", "name", "nested", "value"}, []Row{{"id": float64(1), "name": "a"}, {"id": float64(2), "nested": map[string]any{"UP": true}}, {"value": nil}, {"value": []any{float64(1), float64(2)}}}},
		{`{"NAME":"a","id":1}`, []string{"id", "name"}, []Row{{"name": "a", "id": float64(1)}}},
		{`[]`, []string{}, []Row{}},
		{`{"Id":1,"ID":2}`, []string{"id"}, []Row{{"id": float64(2)}}},
		{`[{"Äpfel":1,"ID":3,"id":2},{"äpfel":4}]`, []string{"id", "äpfel"}, []Row{{"äpfel": float64(1), "id": float64(2)}, {"äpfel": float64(4)}}},
		{`null`, []string{"value"}, []Row{{"value": nil}}},
	} {
		got, err := parseJSONToTable(tc.input, "")
		if err != nil || !reflect.DeepEqual(got.Cols, tc.cols) || !reflect.DeepEqual(got.Rows, tc.rows) {
			t.Fatalf("%s: %v %v", tc.input, got, err)
		}
	}
	lines := "\n {\"id\":1} \r\n {\"ID\":2}\n true\n"
	rs, err := parseJSONLinesToTable(lines)
	if err != nil || !reflect.DeepEqual(rs.Rows, []Row{{"id": float64(1)}, {"id": float64(2)}, {"value": true}}) {
		t.Fatalf("JSONL: %v %v", rs, err)
	}
	a, _ := parseJSONToTable(`[{"x":{"v":1}},{"x":{"v":2}}]`, "")
	b, _ := parseJSONToTable(`[{"x":{"v":1}},{"x":{"v":2}}]`, "")
	a.Rows[0]["x"].(map[string]any)["v"] = 9
	if b.Rows[0]["x"].(map[string]any)["v"] != float64(1) || a.Rows[1]["x"].(map[string]any)["v"] != float64(2) {
		t.Fatal("aliased JSON results")
	}
	for _, input := range []string{`{"x":`, `{} garbage`, `[1,]`} {
		if _, err := parseJSONToTable(input, ""); err == nil {
			t.Fatal("invalid JSON accepted")
		}
	}
	if _, err := parseJSONLinesToTable("{}\ninvalid"); err == nil {
		t.Fatal("invalid JSONL accepted")
	}
}

func TestXMLTablePathsAndErrors(t *testing.T) {
	doc := `<root xmlns:p="urn:test"><records><p:record ID="1"><name lang="en"> A &amp; B </name><value><![CDATA[<ok>]]></value></p:record><p:record ID="2"><name>C</name></p:record></records></root>`
	want := []Row{{"attr_id": "1", "attr_name_lang": "en", "name": "A & B", "value": "<ok>"}, {"attr_id": "2", "name": "C"}}
	for _, path := range []string{"record", "/root/records/record", "records/record", ""} {
		rs, err := parseXMLToTable(doc, path)
		if err != nil || !reflect.DeepEqual(rs.Rows, want) {
			t.Fatalf("path %q: %v %v", path, rs, err)
		}
	}
	for _, doc := range []string{`<root><record>`, `<root><record></root>`, `<root><record><x>&unknown;</x></record></root>`, `<root><record/></root><broken`} {
		for _, path := range []string{"record", "", "absent"} {
			if _, err := parseXMLToTable(doc, path); err == nil {
				t.Fatalf("malformed XML accepted: %s path %s", doc, path)
			}
		}
	}
	if rs, err := parseXMLToTable("", ""); err != nil || len(rs.Rows) != 0 {
		t.Fatalf("empty XML: %v %v", rs, err)
	}
	if rs, err := parseXMLToTable(doc, "absent"); err != nil || len(rs.Rows) != 0 {
		t.Fatalf("missing path: %v %v", rs, err)
	}
}

func TestJSONXMLTableSQL(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	for _, sql := range []string{
		`SELECT name FROM table_from_json('[{"name":"a"},{"name":"b"}]') ORDER BY name`,
		`SELECT name FROM table_from_xml('<root><record><name>a</name></record><record><name>b</name></record></root>', 'record') ORDER BY name`,
	} {
		rs := execSQL(t, db, sql)
		if !reflect.DeepEqual(rs.Rows, []Row{{"name": "a"}, {"name": "b"}}) {
			t.Fatalf("%s: %v", sql, rs)
		}
	}
	if _, err := Execute(t.Context(), db, "default", mustParse(`SELECT * FROM table_from_xml('<root><record>', 'record')`)); err == nil {
		t.Fatal("XML error lost in SQL execution")
	}
}
