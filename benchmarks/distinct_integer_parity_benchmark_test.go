package benchmarks

import "testing"

func BenchmarkParityDistinctIntegerCount(b *testing.B) {
	cases := []struct {
		name  string
		count int
		value func(int) int
	}{
		{"Dense", parityRows, func(i int) int { return i*1723%parityRows - parityRows/2 }},
		{"Wide", parityRows, func(i int) int { return i * 65537 }},
		{"Sparse", 2, func(i int) int { return i%2*12000 - 6000 }},
		{"Repeated", 64, func(i int) int { return i%64 - 32 }},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			for _, e := range parityEngines() {
				b.Run(e.name, func(b *testing.B) {
					db := e.open(b)
					e.indexRows = ""
					seedRowsWithValues(b, db, e, parityRows, func(i int) (float64, int) {
						return 0, tc.value(i)
					})
					b.ReportAllocs()
					for b.Loop() {
						var count int
						err := db.QueryRow(`SELECT COUNT(DISTINCT bucket) FROM bench`).Scan(&count)
						if err != nil || count != tc.count {
							b.Fatalf("distinct count = %d, want %d, err = %v", count, tc.count, err)
						}
					}
				})
			}
		})
	}
}
