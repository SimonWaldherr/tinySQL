package benchmarks

import (
	"database/sql"
	"fmt"
	"math"
	"strings"
	"testing"
)

func BenchmarkParityTimeSeriesForecast(b *testing.B) {
	const series, ticks, window = 4, 1500, 512
	const query = `SELECT series, tick,
		AVG(value) OVER (PARTITION BY series ORDER BY tick ROWS BETWEEN 512 PRECEDING AND 1 PRECEDING)
		FROM metrics ORDER BY series, tick`

	for _, fixture := range []struct {
		name  string
		value func(int, int) float64
	}{
		{"binary", func(sensor, tick int) float64 { return float64((tick%113)-36+sensor*8) / 8 }},
		{"decimal", func(sensor, tick int) float64 { return float64((tick%113)-36+sensor*8) / 10 }},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			want := make([][]float64, series)
			for s := range series {
				want[s] = make([]float64, ticks)
				for tick := 1; tick < ticks; tick++ {
					start := max(0, tick-window)
					for i := start; i < tick; i++ {
						want[s][tick] += fixture.value(s, i)
					}
					want[s][tick] /= float64(tick - start)
				}
			}
			for _, engine := range parityEngines() {
				if !strings.HasSuffix(engine.name, "/mem") {
					continue
				}
				b.Run(engine.name, func(b *testing.B) {
					db := engine.open(b)
					mustExec(b, db, "CREATE TABLE metrics (series TEXT, tick INT, value FLOAT)")
					tx, err := db.Begin()
					if err != nil {
						b.Fatal(err)
					}
					defer tx.Rollback()
					insert, err := tx.Prepare("INSERT INTO metrics VALUES (?, ?, ?)")
					if err != nil {
						b.Fatal(err)
					}
					defer insert.Close()
					labels := make([]string, series)
					for s := range series {
						labels[s] = fmt.Sprintf("sensor-%d", s)
						for tick := range ticks {
							if _, err := insert.Exec(labels[s], tick, fixture.value(s, tick)); err != nil {
								b.Fatal(err)
							}
						}
					}
					if err := tx.Commit(); err != nil {
						b.Fatal(err)
					}
					stmt, err := db.Prepare(query)
					if err != nil {
						b.Fatal(err)
					}
					defer stmt.Close()
					b.ReportAllocs()
					for b.Loop() {
						rows, err := stmt.Query()
						if err != nil {
							b.Fatal(err)
						}
						i := 0
						var label string
						var tick int
						var mean sql.NullFloat64
						for rows.Next() {
							if err := rows.Scan(&label, &tick, &mean); err != nil {
								_ = rows.Close()
								b.Fatal(err)
							}
							if i >= series*ticks || label != labels[i/ticks] || tick != i%ticks ||
								mean.Valid != (tick > 0) || mean.Valid && math.Abs(mean.Float64-want[i/ticks][tick]) > 1e-10 {
								_ = rows.Close()
								b.Fatalf("row %d: %s %d %+v", i, label, tick, mean)
							}
							i++
						}
						if err := rows.Err(); err != nil || i != series*ticks {
							b.Fatalf("forecast returned %d rows: %v", i, err)
						}
					}
				})
			}
		})
	}
}
