package main

import (
	"testing"

	tsql "github.com/SimonWaldherr/tinySQL"
)

type listBenchmarkWriter struct{ writes int }

func (w *listBenchmarkWriter) Write(p []byte) (int, error) {
	w.writes++
	return len(p), nil
}

func (w *listBenchmarkWriter) WriteString(s string) (int, error) {
	w.writes++
	return len(s), nil
}

func BenchmarkCLIListOutput(b *testing.B) {
	const rowCount = 10_000
	db := tsql.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	if _, err := tsql.ExecSQL(b.Context(), db, "default", "CREATE TABLE bench_list (id INT, label TEXT, active BOOL)"); err != nil {
		b.Fatal(err)
	}
	table, err := db.Get("default", "bench_list")
	if err != nil {
		b.Fatal(err)
	}
	table.Rows = make([][]any, rowCount)
	for i := range table.Rows {
		table.Rows[i] = []any{i, "list output", i%2 == 0}
	}
	table.Version++
	cfg := &Config{Tenant: "default", Mode: ModeList}
	var out listBenchmarkWriter
	b.ReportAllocs()
	for b.Loop() {
		if _, err := execute(b.Context(), db, cfg, "SELECT id, label, active FROM bench_list", &out); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(out.writes)/float64(b.N*rowCount), "writes/row")
}
