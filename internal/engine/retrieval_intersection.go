package engine

// retrievalLowerBound finds the first row >= target. Exponential steps keep
// the cost proportional to the logarithm of the gap from the current cursor.
func retrievalLowerBound[ID ~int | ~int32](rows []ID, target int64) int {
	if len(rows) == 0 || int64(rows[0]) >= target {
		return 0
	}
	hi := 1
	for hi < len(rows) && int64(rows[hi]) < target {
		hi *= 2
	}
	lo := hi/2 + 1
	hi = min(hi, len(rows))
	for lo < hi {
		mid := lo + (hi-lo)/2
		if int64(rows[mid]) < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// retrievalIntersectSparse intersects sorted, duplicate-free row IDs when one
// list is much shorter. Exponential seeks skip gaps in the longer list, while
// nearby matches need only a few comparisons. Both input slices stay immutable.
// A nil output counts matches only, for filter-local BM25 document frequency.
func retrievalIntersectSparse[A, B ~int | ~int32](short []A, long []B, out []int32) ([]int32, int) {
	count := 0
	for _, row := range short {
		target := int64(row)
		long = long[retrievalLowerBound(long, target):]
		if len(long) == 0 {
			break
		}
		if int64(long[0]) == target {
			count++
			if out != nil {
				out = append(out, int32(row))
			}
			long = long[1:]
		}
	}
	return out, count
}
