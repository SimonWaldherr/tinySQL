package engine

// dmlRowArena packs statement-owned row storage into small blocks. Each row
// gets a disjoint slice with capacity equal to its width, so append cannot
// overwrite its neighbour. Blocks are never pooled: retained rows and MVCC/WAL
// snapshots own their values for as long as they need them. A surviving row can
// retain at most one 64-row block after its neighbours have been deleted.
type dmlRowArena struct {
	remaining    []any
	rowsPerBlock int
}

func (a *dmlRowArena) row(width int) []any {
	if width == 0 || a.rowsPerBlock <= 1 {
		return make([]any, width)
	}
	if len(a.remaining) < width {
		a.remaining = make([]any, width*a.rowsPerBlock)
	}
	row := a.remaining[:width:width]
	a.remaining = a.remaining[width:]
	return row
}

// A filtered UPDATE starts with individual rows. Recheck the fraction of
// changed candidates at each block boundary so sparse scans stay cheap.
func (a *dmlRowArena) updateRow(raw []any, candidate, count, changed int) []any {
	if len(a.remaining) == 0 && changed >= 8 && a.rowsPerBlock < 64 {
		a.rowsPerBlock = 1
		if changed >= candidate/2 {
			a.rowsPerBlock = min(16, count-candidate)
		}
	}
	row := a.row(len(raw))
	copy(row, raw)
	return row
}
