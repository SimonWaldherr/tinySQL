package engine

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkDocumentScan(b *testing.B) {
	db := storage.NewDB()
	defer db.Close()
	table := storage.NewTable("features", []storage.Column{
		{Name: "pt", Type: storage.TextType}, {Name: "doc", Type: storage.JsonType}, {Name: "path", Type: storage.TextType},
	}, false)
	for i := range 10000 {
		pt := fmt.Sprintf(`{"type":"Point","coordinates":[10.%04d,51.5]}`, i)
		doc := map[string]any{"items": []any{map[string]any{"price": i}}}
		table.Rows = append(table.Rows, []any{pt, doc, "items.0.price"})
	}
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct{ name, expr string }{
		{"Distance", "GEO_DISTANCE(pt," + geoBenchRefPoint + ")"},
		{"Radius", "ST_DWITHIN(pt," + geoBenchRefPoint + ",50000)"},
		{"Longitude", "ST_X(pt)"},
		{"Bounds", "GEO_WITHIN_BBOX(pt,8,49,13,54)"},
		{"GetDynamic", "JSON_GET(doc,path)"},
		{"Set", "JSON_SET(doc,'items[0].price',12)"},
		{"Extend", "JSON_SET(doc,'items[32]',12)"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stmt := mustParse("SELECT COUNT(" + tc.expr + ") AS n FROM features")
			b.ReportAllocs()
			for b.Loop() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != 1 || rs.Rows[0]["n"] != 10000 {
					b.Fatalf("%v: %v", rs, err)
				}
			}
		})
	}
}

func TestCompiledPointScalars(t *testing.T) {
	columns := map[string]int{"p": 0, "other": 1}
	plan := &simpleSelectPlan{colIndex: columns}
	const point = `{"type":"Point","coordinates":[10,51]}`
	for _, sql := range []string{
		"ST_X(p)", "GEO_LAT(p)", "ST_DISTANCE(p," + geoBenchRefPoint + ")", "HAVERSINE(" + geoBenchRefPoint + ",p)",
		"GEO_BEARING(p,other)", "ST_DWITHIN(p,other,1500)", "GEO_WITHIN_BBOX(p,12,52,-4,46)",
		"GEO_LON(JSON_GET(p,'location'))",
	} {
		expr := mustParse("SELECT " + sql).(*Select).Projs[0].Expr
		read := compileRawValue(columns, expr)
		if read == nil {
			t.Fatalf("unbound %s", sql)
		}
		for _, row := range [][]any{
			{point, point}, {[]byte(point), "bad"}, {nil, point}, {"bad", point},
			{map[string]any{"location": point}, point},
			{map[string]any{"type": "Point", "coordinates": []any{12, 52}}, point},
		} {
			want, wantErr := evalRawExpr(plan, row, expr)
			got, err := read(row)
			if !reflect.DeepEqual(got, want) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
				t.Fatalf("%s on %v: got %v / %v, want %v / %v", sql, row, got, err, want, wantErr)
			}
		}
	}
	call := mustParse("SELECT GEO_DISTANCE(p," + geoBenchRefPoint + ")").(*Select).Projs[0].Expr.(*FuncCall)
	param := call.Args[1].(*Literal)
	param.Parameter = true
	read := compileRawValue(columns, call)
	if read == nil {
		t.Fatal("unbound point parameter")
	}
	for _, v := range []any{point, "bad", point} {
		param.Val = v
		got, err := read([]any{point})
		if v == "bad" && err == nil || v == point && (err != nil || got != float64(0)) {
			t.Fatalf("point %v: %v / %v", v, got, err)
		}
	}
}

func TestJSONSetPathCopies(t *testing.T) {
	doc := map[string]any{"items": []any{map[string]any{"v": 1}}}
	for _, tc := range []struct {
		path string
		want any
	}{
		{"items.0.v", map[string]any{"items": []any{map[string]any{"v": 9}}}},
		{"items[3]", map[string]any{"items": []any{map[string]any{"v": 1}, nil, nil, 9}}},
		{"items[2].v", doc},
		{"nested.1.k", map[string]any{"items": doc["items"], "nested": []any{nil, map[string]any{"k": 9}}}},
		{"", 9},
	} {
		expr := mustParse("SELECT JSON_SET(doc,'" + tc.path + "',9)").(*Select).Projs[0].Expr
		read := compileRawValue(map[string]int{"doc": 0}, expr)
		if read == nil {
			t.Fatal(tc.path)
		}
		got, err := read([]any{doc})
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%q: %v / %v", tc.path, got, err)
		}
		if len(doc) != 1 || len(doc["items"].([]any)) != 1 || jsonGet(doc, "items.0.v") != 1 {
			t.Fatalf("modified source: %v", doc)
		}
	}
}
