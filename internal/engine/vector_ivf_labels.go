package engine

import "math/bits"

// Four assignments to at most 64 cells fit in three bytes. The training
// workers own whole groups, including the partially filled final group.
type ivfLabels [][3]byte

func newIVFLabels(rows int) ivfLabels {
	return make(ivfLabels, (rows+3)/4)
}

func (labels ivfLabels) group(i int) uint32 {
	g := labels[i]
	return uint32(g[0]) | uint32(g[1])<<8 | uint32(g[2])<<16
}

func (labels ivfLabels) at(row int) uint8 {
	return uint8(labels.group(row/4) >> (6 * (row & 3)) & 63)
}

func (labels ivfLabels) set(row, cell int) {
	i, shift := row/4, 6*(row&3)
	value := labels.group(i)&^(63<<shift) | uint32(cell)<<shift
	labels[i] = [3]byte{byte(value), byte(value >> 8), byte(value >> 16)}
}

// Append matching physical IDs in order. A worker can start or end in the
// middle of a group. For complete groups load the shared bytes just once.
func (labels ivfLabels) selectRows(dst []int, start, end int, valid []uint64, cells *[ivfMaxCells]uint8) int {
	n := 0
	if valid != nil {
		for i := start; i < end; i++ {
			if ivfRowPresent(valid, i) {
				dst[n] = i
				n += int(cells[labels.at(i)])
			}
		}
		return n
	}
	for start < end && start&3 != 0 {
		dst[n] = start
		n += int(cells[labels.at(start)])
		start++
	}
	for end-start >= 4 {
		v := labels.group(start / 4)
		dst[n] = start
		n += int(cells[v&63])
		dst[n] = start + 1
		n += int(cells[v>>6&63])
		dst[n] = start + 2
		n += int(cells[v>>12&63])
		dst[n] = start + 3
		n += int(cells[v>>18])
		start += 4
	}
	for ; start < end; start++ {
		dst[n] = start
		n += int(cells[labels.at(start)])
	}
	return n
}

func ivfRowPresent(valid []uint64, i int) bool {
	return valid == nil || valid[i/64]&(uint64(1)<<(i&63)) != 0
}

// Seeds are chosen by rank among valid rows. Only the small set of
// centroids needs this translation. Training walks physical slots directly.
func ivfRowByRank(valid []uint64, rank int) int {
	for i, word := range valid {
		if n := bits.OnesCount64(word); rank >= n {
			rank -= n
			continue
		}
		for ; rank > 0; rank-- {
			word &= word - 1
		}
		return 64*i + bits.TrailingZeros64(word)
	}
	panic("IVF training row outside validity mask")
}
