package mbfile

import "context"

// Keep long payloads out of the B-tree cache. Each cursor copies bytes
// into the caller's record before reusing its private window.
const overflowWindow = 64 << 10

func (f *file) readOverflow(ctx context.Context, id uint32, dst []byte) error {
	step := f.size - 4
	limit := overflowWindow
	// Large normalized tiles often occupy several adjacent runs.
	// Stop reading ahead in large chunks after the first discontinuity.
	if len(f.points) > 0 {
		limit = 256 << 10
	}
	sequential := true
	for len(dst) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if id < 2 || id > f.pages {
			return errCorrupt
		}
		pages := int(min(uint32((len(dst)+step-1)/step), uint32(limit/f.size), f.pages-id+1))
		// After a jump, follow one link at a time until adjacency resumes.
		if !sequential {
			pages = 1
		}
		// Streaming scans already own a window. Keep their overflow chains
		// out of the shared random-access cache.
		if pages == 1 && f.scanPath == nil {
			p, _, err := f.get(ctx, id, &f.window)
			if err != nil {
				return err
			}
			next := be.Uint32(p)
			sequential = next == id+1
			id = next
			dst = dst[copy(dst, p[4:]):]
			continue
		}
		size := pages * f.size
		if cap(f.window) < size {
			f.window = make([]byte, min(limit, max(size, 2*cap(f.window))))
		}
		buf := f.window[:size]
		if _, err := f.ReadAt(buf, int64(id-1)*int64(f.size)); err != nil {
			return err
		}
		for len(buf) > 0 && len(dst) > 0 {
			next := be.Uint32(buf)
			dst = dst[copy(dst, buf[4:f.size]):]
			sequential = next == id+1
			id = next
			if !sequential {
				limit = overflowWindow
				break
			}
			buf = buf[f.size:]
		}
	}
	if id != 0 {
		return errCorrupt
	}
	return nil
}
