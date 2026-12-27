package engine

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestViewportPrefersCompositeIndex(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	rangeExec(t, db, "CREATE TABLE points (kind TEXT, lat FLOAT, lon FLOAT, expires INT)")
	rangeExec(t, db, "INSERT INTO points VALUES ('a', 1.0, 3.0, NULL), ('a', 1.0, 3.5, 0), ('a', 1.0, 4.0, 5), ('a', 1.0, 4.1, NULL), ('b', 1.0, 3.0, NULL)")
	const sql = "SELECT lon FROM points WHERE kind = 'a' AND lat BETWEEN 1.0 AND 2.0 AND lon BETWEEN 3.0 AND 4.0 AND (expires IS NULL OR expires > 1)"
	scan := rangeExec(t, db, sql)
	rangeExec(t, db, "CREATE INDEX a_band ON points(kind, lat)")
	rangeExec(t, db, "CREATE INDEX z_box ON points(kind, lat, lon)")
	stmt := mustParseSelect(t, sql)
	plan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: t.Context(), tenant: "default", db: db}, stmt)
	if err != nil || !ok || plan.indexName != "z_box" || len(plan.rowIDs) != 3 {
		t.Fatalf("expected 3 candidates from z_box, got %v, %v, %v", plan, ok, err)
	}
	if got := rangeExec(t, db, sql); !reflect.DeepEqual(got, scan) || len(got.Rows) != 2 {
		t.Fatalf("viewport returned %v, want %v", got, scan)
	}
}

func BenchmarkViewportRangePlan(b *testing.B) {
	for _, competing := range []bool{false, true} {
		b.Run(fmt.Sprintf("bandIndex=%t", competing), func(b *testing.B) {
			db := storage.NewDB()
			b.Cleanup(func() { _ = db.Close() })
			table := storage.NewTable("points", []storage.Column{{Name: "lat", Type: storage.FloatType}, {Name: "lon", Type: storage.FloatType}}, false)
			for i := 0; i < 50000; i++ {
				table.Rows = append(table.Rows, []any{float64(i) / 1000, float64(i%1000) / 100})
			}
			if competing {
				if err := table.CreateSecondaryIndex("a_band", []string{"lat"}, false); err != nil {
					b.Fatal(err)
				}
			}
			if err := table.CreateSecondaryIndex("z_box", []string{"lat", "lon"}, false); err != nil {
				b.Fatal(err)
			}
			if err := db.Put("default", table); err != nil {
				b.Fatal(err)
			}
			runBench(b, db, "SELECT lat FROM points WHERE lat BETWEEN 12.0 AND 14.0 AND lon BETWEEN 3.0 AND 3.05")
		})
	}
}
