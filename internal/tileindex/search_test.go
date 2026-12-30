package tileindex

import "testing"

// Check every position against a linear scan, including odd search widths,
// gaps, both span kinds, empty zooms and the end of a partial directory.
func TestDirectoryLowerBound(t *testing.T) {
	const high = (1 << 30) - 1
	for n := 0; n <= 129; n++ {
		d := &Directory{partial: true}
		d.spans = append(d.spans, tileSpan{1, 1, 7})
		for k := 0; k < n; k++ {
			p := tilePosition(30, high, high-1023+7*k)
			s := tileSpan{p, p + uint64(k%5), int64(k * 10)}
			if k%2 != 0 {
				s.first |= sequential
			}
			d.spans = append(d.spans, s)
		}
		d.indexZooms()
		for y := high - 1023; y <= high; y++ {
			pos := tilePosition(30, high, y)
			wantCovered := pos <= d.spans[len(d.spans)-1].last
			wantFound := false
			var wantRow int64
			for _, s := range d.spans[1:] {
				first := s.first &^ sequential
				if first <= pos && pos <= s.last {
					wantFound = true
					wantRow = s.rowID
					if s.first&sequential != 0 {
						wantRow += int64(pos - first)
					}
					break
				}
			}
			row, found, covered := d.Find("", 30, high, y)
			if row != wantRow || found != wantFound || covered != wantCovered {
				t.Fatalf("n=%d y=%d got (%d,%t,%t), want (%d,%t,%t)", n, y, row, found, covered, wantRow, wantFound, wantCovered)
			}
		}
	}
}
