package search

import "math"

// PackedRowBatch borrows consecutive BLOBs for one worker. Physical row IDs
// are implicit, so a failed batch must be replayed from its first row.
type PackedRowBatch struct {
	data [64][]byte
	Sums [64]PackedCosineSums
	L2   [64]float64
}

// Score widens float32 coordinates in registers. Dot products share the
// cosine kernel so Norm2 can flag non-finite rows even for a zero query.
func (b *PackedRowBatch) Score(rows [][]any, col int, query []float64, l2 bool) bool {
	n := len(rows)
	if n == 0 || n > len(b.data) || col < 0 || len(query) == 0 || len(query)%16 != 0 || len(query) > math.MaxInt/4 {
		return false
	}
	width := 4 * len(query)
	for i, row := range rows {
		if col >= len(row) {
			return false
		}
		raw, _ := row[col].([]byte)
		if len(raw) != width {
			return false
		}
		b.data[i] = raw
	}
	if l2 {
		return packedL2Batch(b.data[:n], query, b.L2[:n])
	}
	return packedCosineBatch(b.data[:n], query, b.Sums[:n])
}
