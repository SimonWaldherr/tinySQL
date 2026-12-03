package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// All input keys already exist, as in a repeated inventory import.
func BenchmarkUpsertBatch(b *testing.B) {
	for _, n := range []int{1, 256} {
		values := make([]string, n)
		for i := range n {
			values[i] = fmt.Sprintf("(%d, 1, 'stock')", i)
		}
		insert := "INSERT INTO inventory VALUES " + strings.Join(values, ",")
		for _, tc := range []struct{ name, clause string }{
			{"Update", "DO UPDATE SET qty = qty + excluded.qty, note = excluded.note"},
			{"Skip", "DO UPDATE SET qty = excluded.qty WHERE qty < 0"},
			{"DoNothing", "DO NOTHING"},
		} {
			b.Run(fmt.Sprintf("%s/%d", tc.name, n), func(b *testing.B) {
				db := storage.NewDB()
				b.Cleanup(func() { _ = db.Close() })
				for _, sql := range []string{"CREATE TABLE inventory (id INT PRIMARY KEY, qty INT, note TEXT)", insert} {
					if _, err := Execute(b.Context(), db, "default", mustParse(sql)); err != nil {
						b.Fatal(err)
					}
				}
				stmt := mustParse(insert + " ON CONFLICT (id) " + tc.clause)
				b.ReportAllocs()
				for b.Loop() {
					if _, err := Execute(b.Context(), db, "default", stmt); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
	b.Run("ValueOnlyIndexed", func(b *testing.B) {
		db := storage.NewDB()
		b.Cleanup(func() { _ = db.Close() })
		for _, sql := range []string{
			"CREATE TABLE inventory (id INT PRIMARY KEY, qty INT, sku TEXT, bin TEXT, seller TEXT)",
			"CREATE INDEX stock_sku ON inventory (sku)",
			"CREATE INDEX stock_bin ON inventory (bin)",
			"CREATE INDEX stock_seller ON inventory (seller)",
			"CREATE UNIQUE INDEX stock_sku_bin ON inventory (sku, bin)",
			"CREATE INDEX stock_sku_seller ON inventory (sku, seller)",
			"CREATE INDEX stock_bin_seller ON inventory (bin, seller)",
			"INSERT INTO inventory VALUES (1, 1, 'SKU1', 'A1', 'S1')",
		} {
			if _, err := Execute(b.Context(), db, "default", mustParse(sql)); err != nil {
				b.Fatal(err)
			}
		}
		statements := []Statement{
			mustParse("INSERT INTO inventory (id, qty) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET qty = excluded.qty"),
			mustParse("INSERT INTO inventory (id, qty) VALUES (1, 3) ON CONFLICT (id) DO UPDATE SET qty = excluded.qty"),
		}
		b.ReportAllocs()
		i := 1
		for b.Loop() {
			i ^= 1
			if _, err := Execute(b.Context(), db, "default", statements[i]); err != nil {
				b.Fatal(err)
			}
		}
		result, err := Execute(b.Context(), db, "default", mustParse("SELECT qty FROM inventory WHERE id = 1"))
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 1 || result.Rows[0]["qty"] != i+2 {
			b.Fatalf("qty after repeated updates = %v, want %d", result.Rows, i+2)
		}
	})
}
