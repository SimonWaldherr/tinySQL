package tileindex

import "testing"

func TestDirectoryCoverage(t *testing.T) {
	const high = (1 << 30) - 1
	d := &Directory{tenant: "main", spans: []tileSpan{
		{tilePosition(0, 0, 0), tilePosition(0, 0, 0), 1},
		{tilePosition(1, 0, 1), tilePosition(1, 1, 1), 2},
		{tilePosition(30, high, high-1), tilePosition(30, high, high-1), 3},
	}}
	d.indexZooms()
	for _, tc := range []struct {
		z, x, y int
		row     int64
	}{
		{0, 0, 0, 1}, {1, 0, 0, 0}, {1, 0, 1, 2}, {1, 1, 0, 2}, {1, 1, 1, 2}, {2, 0, 0, 0}, {30, high, high - 1, 3}, {30, high, high, 0},
	} {
		row, found, covered := d.Find("main", tc.z, tc.x, tc.y)
		if !covered || found != (tc.row != 0) || row != tc.row {
			t.Errorf("%+v: row=%d found=%t covered=%t", tc, row, found, covered)
		}
	}
	d.partial = true
	if _, _, covered := d.Find("main", 30, high, high); covered {
		t.Error("unscanned key reported as missing")
	}
	if _, found, covered := d.Find("main", 2, 0, 0); found || !covered {
		t.Error("gap not covered")
	}
}

func TestSequentialAndConstantSpans(t *testing.T) {
	d := &Directory{}
	for _, s := range []tileSpan{
		{16, 16, 5}, {17, 17, 6}, {18, 18, 7},
		{19, 20, 8}, {21, 21, 10}, {23, 23, 12},
		{24, 24, 0}, {25, 25, 1}, {26, 26, 4},
	} {
		d.spans = appendResolved(d.spans, s)
	}
	d.indexZooms()
	if len(d.spans) != 6 {
		t.Fatalf("spans: %+v", d.spans)
	}
	for i, want := range []int64{5, 6, 7, 8, 8, 10, -1, 12, 0, 1, 4} {
		got, found, covered := d.Find("", 2, i/4, i%4)
		if !covered || found != (want >= 0) || (found && got != want) {
			t.Errorf("position %d: row=%d found=%t covered=%t want=%d", i, got, found, covered, want)
		}
	}
}

func BenchmarkDirectoryFind(b *testing.B) {
	d := &Directory{}
	for z := 6; z <= 19; z++ {
		for i := 0; i < 4096; i++ {
			p := tilePosition(z, i>>6, i&63)
			d.spans = append(d.spans, tileSpan{p, p, int64(i)})
		}
	}
	d.indexZooms()
	for _, z := range []int{14, 22} {
		if z == 22 {
			d.partial = true
		}
		name := "hit"
		if z == 22 {
			name = "outside"
		}
		b.Run(name, func(b *testing.B) {
			n := 0
			for b.Loop() {
				n = (n + 733) & 4095
				row, ok, covered := d.Find("", z, n>>6, n&63)
				if z == 14 && (!ok || row != int64(n)) || z == 22 && covered {
					b.Fatal("wrong lookup")
				}
			}
		})
	}
}
