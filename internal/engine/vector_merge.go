package engine

const (
	vecFullMergeMin = 1024
	vecMergeMaxRuns = 64
)

type vecSearchWorkerResult struct {
	heapRows vecScoredHeap
	err      error
}

// When most candidates are requested, sort each private heap on the
// worker that scored it. For smaller k the merge can reuse a worker heap
// and reject many candidates without ordering them.
func rankVecWorkers(count, k, workers int) bool {
	return workers >= 2 && workers <= vecMergeMaxRuns && k >= vecFullMergeMin &&
		k >= count/2 && k > (count+workers-1)/workers
}

func (result *vecSearchWorkerResult) finish(rows vecScoredHeap, err error, rank bool) {
	if rank && err == nil {
		sortVecResultHeap(rows)
	}
	result.heapRows, result.err = rows, err
}

// Worker heaps belong to this request. When one already has enough capacity,
// consume it as the merge heap instead of copying its entries into a new one.
// Large k retains a bounded reservation rather than growing a worker buffer.
func mergeVecSearchResults(results []vecSearchWorkerResult, k, candidateCount int) ([]vecScoredRow, error) {
	var merged vecScoredHeap
	haveHeap := false
	capacity := max(0, min(k, candidateCount))
	if k >= vecFullMergeMin {
		if rows, ok := mergeFullVecHeaps(results, k, capacity); ok {
			return rows, nil
		}
	}
	for i := range results {
		if results[i].err != nil {
			return nil, results[i].err
		}
		if !haveHeap {
			haveHeap = true
			if cap(results[i].heapRows) >= capacity {
				merged = results[i].heapRows
				results[i].heapRows = nil
				continue
			}
			merged = *newScoredHeap(k, candidateCount)
		}
		for _, row := range results[i].heapRows {
			pushTopK(&merged, row.rowIdx, row.distance, k)
		}
	}
	return topKFromHeap(&merged, k), nil
}

type vecMergeHead struct {
	row    vecScoredRow
	worker int
}

// When every worker candidate fits, sort the owned worker heaps and merge
// their runs. This avoids inserting the entire union into another large heap.
// Reserve exactly the union's size, and only use this path when the previous
// merge would also allocate: retain its zero-allocation worker-buffer reuse.
func mergeFullVecHeaps(results []vecSearchWorkerResult, k, capacity int) ([]vecScoredRow, bool) {
	if len(results) < 2 || len(results) > vecMergeMaxRuns || cap(results[0].heapRows) >= capacity {
		return nil, false
	}
	total := 0
	for _, result := range results {
		if result.err != nil || len(result.heapRows) > k-total {
			return nil, false
		}
		total += len(result.heapRows)
	}
	if total < vecFullMergeMin {
		return nil, false
	}
	var bounds [vecMergeMaxRuns]struct{ low, high int }
	for worker, result := range results {
		for pos, row := range result.heapRows {
			if !vecScoredRowReorderable(row) || pos > 0 && result.heapRows.Less(pos, (pos-1)/2) {
				return nil, false
			}
			if pos == 0 {
				bounds[worker].low, bounds[worker].high = row.rowIdx, row.rowIdx
			} else {
				bounds[worker].low = min(bounds[worker].low, row.rowIdx)
				bounds[worker].high = max(bounds[worker].high, row.rowIdx)
			}
		}
		// Worker scans normally own disjoint row ranges. Overlapping ranges
		// can also indicate aliased input buffers; leave those inputs intact
		// for the original merge rather than sorting one run under another.
		if len(result.heapRows) != 0 {
			for previous := 0; previous < worker; previous++ {
				if len(results[previous].heapRows) != 0 && bounds[previous].low <= bounds[worker].high && bounds[worker].low <= bounds[previous].high {
					return nil, false
				}
			}
		}
	}
	for i := range results {
		sortVecResultHeap(results[i].heapRows)
	}
	rows, err := mergeRankedVecWorkers(results, total)
	return rows, err == nil
}

// Consume best-first runs. Each worker heap is private to the scan, so
// only the final prefix needs a destination buffer.
func mergeRankedVecWorkers(results []vecSearchWorkerResult, k int) ([]vecScoredRow, error) {
	var runs [vecMergeMaxRuns][]vecScoredRow
	var headStorage [vecMergeMaxRuns]vecMergeHead
	heads := headStorage[:0]
	total := 0
	for worker, result := range results {
		if result.err != nil {
			return nil, result.err
		}
		run := result.heapRows
		results[worker].heapRows = nil
		if len(run) != 0 {
			total += len(run)
			runs[worker] = run
			heads = append(heads, vecMergeHead{row: run[0], worker: worker})
		}
	}
	if len(heads) == 0 {
		return nil, nil
	}
	n := min(k, total)
	if len(heads) == 1 {
		run := runs[heads[0].worker]
		if cap(run) == n {
			return run, nil
		}
		rows := make([]vecScoredRow, n)
		copy(rows, run)
		return rows, nil
	}
	rows := make([]vecScoredRow, n)
	if len(heads) == 2 {
		mergeVecRuns(rows, runs[heads[0].worker], runs[heads[1].worker])
	} else {
		mergeVecRunHeads(rows, runs[:len(results)], heads)
	}
	return rows, nil
}

func mergeVecRunHeads(rows []vecScoredRow, runs [][]vecScoredRow, heads []vecMergeHead) {
	var positions [vecMergeMaxRuns]int
	for parent := len(heads)/2 - 1; parent >= 0; parent-- {
		vecMergeHeadDown(heads, parent)
	}
	for pos := range rows {
		head := heads[0]
		if len(heads) == 1 {
			copy(rows[pos:], runs[head.worker][positions[head.worker]:])
			return
		}
		rows[pos] = head.row
		positions[head.worker]++
		if next := positions[head.worker]; next < len(runs[head.worker]) {
			heads[0].row = runs[head.worker][next]
		} else {
			heads[0] = heads[len(heads)-1]
			heads = heads[:len(heads)-1]
		}
		vecMergeHeadDown(heads, 0)
	}
}

func mergeVecRuns(rows, left, right []vecScoredRow) {
	pos := 0
	for pos < len(rows) && len(left) != 0 && len(right) != 0 {
		if vecScoredRowLess(right[0], left[0]) {
			rows[pos] = right[0]
			right = right[1:]
		} else {
			rows[pos] = left[0]
			left = left[1:]
		}
		pos++
	}
	pos += copy(rows[pos:], left)
	copy(rows[pos:], right)
}

func vecMergeHeadDown(heads []vecMergeHead, parent int) {
	for {
		left := 2*parent + 1
		if left >= len(heads) {
			return
		}
		child := left
		if right := left + 1; right < len(heads) && vecScoredRowLess(heads[right].row, heads[left].row) {
			child = right
		}
		if !vecScoredRowLess(heads[child].row, heads[parent].row) {
			return
		}
		heads[child], heads[parent] = heads[parent], heads[child]
		parent = child
	}
}
