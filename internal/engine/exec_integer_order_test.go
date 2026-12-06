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
		table.Rows[i] = []any{int64(math.MinInt64 + i), "original"}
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
