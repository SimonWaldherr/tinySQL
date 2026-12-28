package engine

import (
	"math"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestPhysicalIntegerPageAfterMutations(t *testing.T) {
	const n = 2048
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("events", []storage.Column{
		{Name: "sequence", Type: storage.Int64Type},
		{Name: "label", Type: storage.TextType},
	}, false)
	table.Rows = make([][]any, n)
	for i := range table.Rows {
		table.Rows[i] = []any{math.MinInt64 + int64(i), "original"}
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{
		"ORDER BY sequence ASC LIMIT 5 OFFSET 2000",
		"ORDER BY sequence DESC NULLS FIRST LIMIT 5 OFFSET 2000",
		"ORDER BY sequence DESC OFFSET 2045",
		"ORDER BY sequence ASC LIMIT 5 OFFSET 3000",
	} {
		sql := "SELECT sequence,label FROM events "
		want := execSQL(t, db, sql+"WHERE 1=1 "+suffix)
		got := execSQL(t, db, sql+suffix)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v, want %v", suffix, got, want)
		}
		columns, err := ExecuteColumnar(t.Context(), db, "default", mustParse(sql+suffix))
		if err != nil || !reflect.DeepEqual(*columns, columnarFromRows(want)) {
			t.Fatalf("%s: columnar result %v, err %v", suffix, columns, err)
		}
	}

	const latest = "SELECT label FROM events ORDER BY sequence DESC NULLS FIRST LIMIT 3"
	requireLabels := func(want ...string) {
		t.Helper()
		result := execSQL(t, db, latest)
		got := make([]string, len(result.Rows))
		for i, row := range result.Rows {
			got[i] = row["label"].(string)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	execSQL(t, db, "INSERT INTO events VALUES (9223372036854775807, 'append')")
	requireLabels("append", "original", "original")
	execSQL(t, db, "INSERT INTO events VALUES (9223372036854775807, 'tie')")
	requireLabels("append", "tie", "original")
	execSQL(t, db, "UPDATE events SET sequence=NULL WHERE label='tie'")
	requireLabels("tie", "append", "original")
	execSQL(t, db, "DELETE FROM events WHERE label='tie'")
	requireLabels("append", "original", "original")
	execSQL(t, db, "UPDATE events SET sequence=9223372036854775807, label='updated' WHERE sequence=-9223372036854775804")
	requireLabels("updated", "append", "original")
}

func TestIntegerRangeMatchesScan(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	table := storage.NewTable("readings", []storage.Column{
		{Name: "seq", Type: storage.Int64Type},
		{Name: "sensor", Type: storage.IntType},
	}, false)
	for i := range 4096 {
		table.Rows = append(table.Rows, []any{int64(i * 3), i % 7})
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	check := func(query, suffix string) {
		t.Helper()
		want := execSQL(t, db, query+" AND TRUE "+suffix)
		stmt := mustParse(query + " " + suffix)
		got, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s %s: got %v, %v, want %v", query, suffix, got, err, want)
		}
		columns, err := ExecuteColumnar(t.Context(), db, "default", stmt)
		if err != nil || !reflect.DeepEqual(*columns, columnarFromRows(want)) {
			t.Fatalf("%s %s: columnar result %v, %v, want %v", query, suffix, columns, err, want)
		}
	}
	const page = "SELECT seq, sensor FROM readings WHERE "
	const summary = "SELECT COUNT(*), COUNT(seq), COUNT(NULL), MIN(seq), MAX(seq) FROM readings WHERE "
	for _, predicate := range []string{
		"999 < seq AND seq <= 1050", "seq BETWEEN 3000 AND 3000", "seq BETWEEN 50 AND 5",
		"seq > 9223372036854775807", "seq BETWEEN 301 AND 399 AND sensor > 3", "seq > 300.5",
	} {
		check(page+predicate, "ORDER BY seq LIMIT 6 OFFSET 2")
		check(page+predicate, "ORDER BY seq DESC LIMIT 3 OFFSET 1")
		check(summary+predicate, "")
	}
	check(page+"seq BETWEEN 100 AND 120", "")
	check(summary+"seq >= 12270", "HAVING COUNT(*) > 2 LIMIT 1")
	check(summary+"seq >= 12270", "LIMIT 1 OFFSET 1")
	check("SELECT sensor, SUM(seq), AVG(seq) FROM readings WHERE seq BETWEEN 300 AND 9500", "GROUP BY sensor ORDER BY sensor")
	check("SELECT sensor, SUM(seq), COUNT(*) FROM readings WHERE seq BETWEEN 30 AND 45", "GROUP BY sensor ORDER BY sensor")
	check("SELECT MIN(sensor), MAX(seq), COUNT(*) FILTER (WHERE sensor=3) FROM readings WHERE seq < 50", "")

	// A repeated maximum can have two equivalent Go representations. The
	// aggregate must return the first one, and DESC must keep tie order.
	execSQL(t, db, "INSERT INTO readings VALUES (12285, 10)")
	check(summary+"seq >= 12270", "")
	check(page+"seq >= 12270", "ORDER BY seq DESC LIMIT 3")
	execSQL(t, db, "UPDATE readings SET seq = NULL WHERE sensor = 10")
	check(summary+"seq >= 12270", "")
	execSQL(t, db, "UPDATE readings SET seq = 2 WHERE sensor = 10")
	check(page+"seq BETWEEN 0 AND 5", "ORDER BY seq")
	check(summary+"seq BETWEEN 0 AND 5", "")
}

func TestIntegerRangeRebind(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	table := storage.NewTable("series", []storage.Column{{Name: "id", Type: storage.IntType}}, false)
	for i := range 2048 {
		table.Rows = append(table.Rows, []any{i})
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"SELECT id FROM series WHERE id > 0 ORDER BY id LIMIT 4",
		"SELECT COUNT(*), MIN(id), MAX(id) FROM series WHERE id > 0",
	} {
		stmt := mustParse(sql).(*Select)
		bound := stmt.Where.(*Binary).Right.(*Literal)
		bound.Parameter = true
		fallback := *stmt
		fallback.Where = &Binary{Op: "AND", Left: stmt.Where, Right: &Literal{Val: true}}
		for _, value := range []any{2043, int64(math.MaxInt64), nil, 12.5, int64(math.MinInt64), 100} {
			bound.Val = value
			got, err := Execute(t.Context(), db, "default", stmt)
			want, scanErr := Execute(t.Context(), db, "default", &fallback)
			if err != nil || scanErr != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("%s, bound %v: got %v, %v, want %v, %v", sql, value, got, err, want, scanErr)
			}
		}
	}
	stream, err := ExecuteStream(t.Context(), db, "default", mustParse("SELECT id FROM series WHERE id BETWEEN 2042 AND 2046"))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var ids []any
	for stream.Next() {
		ids = append(ids, stream.Row()["id"])
	}
	if err := stream.Err(); err != nil || !reflect.DeepEqual(ids, []any{2042, 2043, 2044, 2045, 2046}) {
		t.Fatalf("stream: got %v, %v", ids, err)
	}
}

func TestIntegerRangeIndependentColumns(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	table := storage.NewTable("samples", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "tick", Type: storage.IntType},
	}, false)
	for i := range 2048 {
		table.Rows = append(table.Rows, []any{i, i / 2})
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, "SELECT id FROM samples WHERE id > 1 LIMIT 1")
	if cachedIntegerOrder(table, 0).current(table) {
		t.Fatal("limited scan verified the whole column")
	}
	const query = "SELECT COUNT(*) AS n, MIN(id) AS lo, MAX(id) AS hi FROM samples"
	want := []Row{{"n": 2048, "lo": 0, "hi": 2047}}
	if got := execSQL(t, db, query); !reflect.DeepEqual(got.Rows, want) {
		t.Fatalf("summary: got %v, want %v", got.Rows, want)
	}
	got := execSQL(t, db, "SELECT id FROM samples WHERE tick BETWEEN 5 AND 6 ORDER BY tick LIMIT 2 OFFSET 1")
	if !reflect.DeepEqual(got.Rows, []Row{{"id": 11}, {"id": 12}}) {
		t.Fatalf("page across equal keys: %v", got.Rows)
	}
	for i, kind := range []integerOrderKind{integerOrderStrict, integerOrderAscending} {
		if proof := cachedIntegerOrder(table, i); !proof.current(table) || proof.kind != kind {
			t.Fatalf("column %d: unexpected order %+v", i, proof)
		}
	}
	execSQL(t, db, "INSERT INTO samples VALUES (2048, 1)")
	if got := execSQL(t, db, "SELECT COUNT(*) AS n FROM samples WHERE tick <= 1"); got.Rows[0]["n"] != 5 {
		t.Fatalf("out-of-order append: %v", got.Rows)
	}
	if got := execSQL(t, db, query); got.Rows[0]["hi"] != 2048 {
		t.Fatalf("ordered append: %v", got.Rows)
	}
}
