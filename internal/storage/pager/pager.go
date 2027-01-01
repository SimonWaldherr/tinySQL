package pager

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"
)

// ───────────────────────────────────────────────────────────────────────────
// Buffer Pool / Pager
// ───────────────────────────────────────────────────────────────────────────
//
// The Pager is the central I/O layer. It manages the database file, the WAL,
// the buffer pool (page cache with dirty tracking), the free-list, and the
// superblock. All page reads and writes go through the Pager so that CRC
// validation and WAL logging happen automatically.

// PageFrame is an in-memory cached page.
type PageFrame struct {
	id     PageID
	dirty  bool
	hot    bool // in the read-only LRU's protected prefix
	buf    []byte
	lsn    LSN // LSN of last modification
	pinned int // pin count (>0 = cannot evict)
	prev   *PageFrame
	next   *PageFrame
}

// BufferPoolConfig configures the page buffer pool.
type BufferPoolConfig struct {
	MaxPages int // maximum number of cached pages (default 1024)
}

// PageBufferPool is an LRU page cache with dirty-page tracking.
type PageBufferPool struct {
	mu       sync.Mutex
	maxPages int
	pages    map[PageID]*PageFrame
	readOnly bool
	closed   bool
	// dirty mirrors the subset of pages that currently have dirty == true, so
	// Checkpoint (and anything else that needs the dirty set) doesn't have to
	// scan every resident frame -- an append-heavy workload calls Checkpoint
	// once per AppendRows batch (see backend.go), and that scan previously
	// cost O(MaxCachePages) even when only a handful of frames were dirty.
	dirty map[PageID]*PageFrame
	// A failed eviction remains conclusive until a clean page becomes
	// unpinned, a page is cleaned, or an evictable frame enters the cache.
	noEvictable bool
	// loads coordinates a cold read of one page. It is intentionally scoped to
	// a PageID, so unrelated cold pages still issue I/O in parallel while a
	// stampede for one tile/index page performs exactly one physical read.
	loads map[PageID]*pageLoad
	// Transient read-only frames serve callers until their last unpin when
	// the bounded cache cannot admit them. One frame owns each PageID.
	transient map[PageID]*PageFrame
	// A read-only hit promotes a page into a protected prefix, capped at
	// half the cache. First reads enter just after it, so a long scan
	// recycles its own pages instead of displacing a hot lookup path.
	hotTail  *PageFrame
	hotCount int
	coldRun  uint64
	// LRU doubly-linked list, most recent first in each segment.
	head *PageFrame
	tail *PageFrame
}

// The first reader reserves a nil map entry under PageBufferPool.mu.
// Only a second reader allocates a pageLoad and notification channel.
// Waiters reserve a pin on the result before the leader publishes it. They
// can then take the same buffer even if the leader unpins before they wake.
type pageLoad struct {
	done    chan struct{}
	buf     []byte
	err     error
	waiters int
}

// Keep a small reserve of common-sized read-only pages across open handles.
// ReadAt fills the complete buffer before a new frame can publish it.
var readOnlyPageBuffers = make(chan *[DefaultPageSize]byte, 32)

func takeReadOnlyPageBuffer(size int) []byte {
	if size == DefaultPageSize {
		select {
		case buf := <-readOnlyPageBuffers:
			return buf[:]
		default:
		}
	}
	return make([]byte, size)
}

func recycleReadOnlyPageBuffer(buf []byte) {
	if len(buf) == DefaultPageSize && cap(buf) == DefaultPageSize {
		select {
		case readOnlyPageBuffers <- (*[DefaultPageSize]byte)(buf):
		default:
		}
	}
}

func newPageBufferPool(maxPages int, readOnly bool) *PageBufferPool {
	if maxPages <= 0 {
		maxPages = 1024
	}
	initialPages := min(maxPages, 1024)
	if readOnly {
		// Short-lived readers may only touch a few leaves. Grow their map as
		// needed while keeping the configured admission ceiling.
		initialPages = min(initialPages, 32)
	}
	pool := &PageBufferPool{
		maxPages:  maxPages,
		pages:     make(map[PageID]*PageFrame, initialPages),
		readOnly:  readOnly,
		dirty:     make(map[PageID]*PageFrame),
		loads:     make(map[PageID]*pageLoad),
		transient: make(map[PageID]*PageFrame),
	}
	return pool
}

func (bp *PageBufferPool) get(id PageID) (*PageFrame, bool) {
	f, ok := bp.pages[id]
	if ok {
		bp.moveToFront(f)
	}
	return f, ok
}

func (bp *PageBufferPool) put(f *PageFrame) {
	if existing, exists := bp.pages[f.id]; exists {
		bp.moveToFront(existing)
		return
	}
	// Evict if at capacity.
	for len(bp.pages) >= bp.maxPages {
		if bp.evictOne() == nil {
			break // all pages pinned — cannot evict
		}
	}
	bp.pages[f.id] = f
	bp.pushFront(f)
	if f.pinned == 0 && !f.dirty {
		bp.noEvictable = false
	}
}

// putReadOnly inserts a just-loaded page while bp.mu is held. When all
// cached frames are pinned, track the new frame separately until its pins
// are released. Waiting here could deadlock on a pinned BLOB's overflow.
func (bp *PageBufferPool) putReadOnly(f *PageFrame) {
	if len(bp.pages) >= bp.maxPages {
		victim := bp.evictOne()
		if victim == nil {
			bp.transient[f.id] = f
			return
		}
		recycleReadOnlyPageBuffer(victim.buf)
	}
	// If the working set changes to a cycle larger than the probationary
	// segment, none of its pages may survive to a second access. After
	// eight cache volumes of misses, let each admission reclaim one
	// protected slot until reads start hitting again.
	if bp.hotTail != nil {
		if bp.coldRun/8 >= uint64(bp.maxPages) {
			bp.demoteOldest()
		} else {
			bp.coldRun++
		}
	}
	bp.pages[f.id] = f
	if last := bp.hotTail; last != nil {
		f.prev, f.next = last, last.next
		if f.next != nil {
			f.next.prev = f
		} else {
			bp.tail = f
		}
		last.next = f
	} else {
		bp.pushFront(f)
	}
	if f.pinned == 0 {
		bp.noEvictable = false
	}
}

func (bp *PageBufferPool) unpin(id PageID) {
	if f := bp.transient[id]; f != nil {
		f.pinned--
		if f.pinned == 0 {
			delete(bp.transient, id)
			recycleReadOnlyPageBuffer(f.buf)
		}
		return
	}
	// Releasing a read-only pin is not a second access.
	if f := bp.pages[id]; f != nil && f.pinned > 0 {
		if !bp.readOnly {
			bp.moveToFront(f)
		}
		f.pinned--
		if f.pinned == 0 {
			if bp.closed {
				bp.remove(id)
			} else if bp.noEvictable && !f.dirty {
				bp.noEvictable = false
			}
		}
	}
}

func (bp *PageBufferPool) remove(id PageID) {
	f, ok := bp.pages[id]
	if !ok {
		return
	}
	bp.detach(f)
	if bp.readOnly && f.pinned == 0 {
		recycleReadOnlyPageBuffer(f.buf)
	}
}

// detach transfers ownership of the frame and buffer to the caller.
func (bp *PageBufferPool) detach(f *PageFrame) {
	bp.unlink(f)
	delete(bp.pages, f.id)
	delete(bp.dirty, f.id)
}

// markDirty flags f as dirty and records it in the incremental dirty set.
func (bp *PageBufferPool) markDirty(f *PageFrame) {
	f.dirty = true
	bp.dirty[f.id] = f
}

func (bp *PageBufferPool) markClean(f *PageFrame) {
	f.dirty = false
	delete(bp.dirty, f.id)
	if f.pinned == 0 {
		bp.noEvictable = false
	}
}

// evictOne removes the least-recently-used clean, unpinned page.
// Returns the detached frame, or nil if no page can be evicted.
//
// A dirty page is the only in-memory copy of a committed WAL page until the
// next checkpoint. Dropping it would make a later B-Tree read fall back to an
// older/truncated main file. Read-only serving has no dirty pages, so its
// cache remains strictly bounded; mutable imports may temporarily exceed the
// target while a transaction is being built, but never lose durability.
func (bp *PageBufferPool) evictOne() *PageFrame {
	if bp.noEvictable {
		return nil
	}
	for f := bp.tail; f != nil; f = f.prev {
		if f.pinned == 0 && !f.dirty {
			bp.detach(f)
			return f
		}
	}
	bp.noEvictable = true
	return nil
}

func (bp *PageBufferPool) pushFront(f *PageFrame) {
	f.prev = nil
	f.next = bp.head
	if bp.head != nil {
		bp.head.prev = f
	}
	bp.head = f
	if bp.tail == nil {
		bp.tail = f
	}
}

func (bp *PageBufferPool) unlink(f *PageFrame) {
	if f.hot {
		if bp.hotTail == f {
			bp.hotTail = f.prev
		}
		bp.hotCount--
		f.hot = false
	}
	if f.prev != nil {
		f.prev.next = f.next
	} else {
		bp.head = f.next
	}
	if f.next != nil {
		f.next.prev = f.prev
	} else {
		bp.tail = f.prev
	}
	f.prev = nil
	f.next = nil
}

func (bp *PageBufferPool) moveToFront(f *PageFrame) {
	bp.coldRun = 0
	if bp.head == f && (!bp.readOnly || f.hot) {
		return
	}
	bp.unlink(f)
	bp.pushFront(f)
	if bp.readOnly && bp.maxPages > 1 {
		f.hot = true
		bp.hotCount++
		if bp.hotTail == nil {
			bp.hotTail = f
		}
		if bp.hotCount > bp.maxPages/2 {
			bp.demoteOldest()
		}
	}
}

// Demotion only shifts the boundary. The former protected tail is
// already the first node of the probationary segment.
func (bp *PageBufferPool) demoteOldest() {
	bp.hotTail.hot = false
	bp.hotTail = bp.hotTail.prev
	bp.hotCount--
}

// ───────────────────────────────────────────────────────────────────────────
// Pager
// ───────────────────────────────────────────────────────────────────────────

// PagerConfig configures a Pager.
type PagerConfig struct {
	IOProfile     IOProfile
	DBPath        string
	WALPath       string
	PageSize      int
	MaxCachePages int   // buffer pool capacity (0 = default 1024)
	MaxCacheBytes int64 // when positive, use the stored page size to set capacity
	ReadOnly      bool
	// ArtifactBuild is only for a fresh, disposable database whose caller
	// abandons it on error and syncs it before publishing it.
	ArtifactBuild bool
	// CompactIntegerRows selects the row encoding when creating the file.
	CompactIntegerRows bool
}

// Pager manages page-level I/O, WAL, buffer pool, and free-list.
type Pager struct {
	profile  IOProfile
	routes   rowRoutes
	limits   ioLimits
	mu       sync.RWMutex
	file     *os.File
	wal      *WALFile
	pool     *PageBufferPool
	sb       *Superblock
	freeMgr  *FreeManager
	pageSize int
	path     string
	walPath  string
	readOnly bool
	closed   bool

	checkpointBuf []byte // bounded scratch for contiguous checkpoint writes
	overflowFirst PageID
	overflowRun   []byte // sealed overflow pages waiting for a private-build write

	pageReads        atomic.Int64
	readCalls        atomic.Int64
	checkpointWrites atomic.Int64
	cacheHits        atomic.Int64
	cacheMisses      atomic.Int64
}

// OpenPager opens or creates a page-based database.
func OpenPager(cfg PagerConfig) (*Pager, error) {
	profile, err := ParseIOProfile(string(cfg.IOProfile))
	if err != nil {
		return nil, err
	}
	ps := cfg.PageSize
	if ps == 0 {
		ps = DefaultPageSize
	}
	if ps < MinPageSize || ps > MaxPageSize || ps&(ps-1) != 0 {
		return nil, fmt.Errorf("invalid page size %d", ps)
	}

	isNew := false
	flags := os.O_RDWR | os.O_CREATE
	if cfg.ArtifactBuild {
		if cfg.ReadOnly {
			return nil, fmt.Errorf("artifact build requires a writable pager")
		}
		flags |= os.O_EXCL
		isNew = true
	} else if cfg.ReadOnly {
		flags = os.O_RDONLY
	} else {
		_, err := os.Stat(cfg.DBPath)
		isNew = os.IsNotExist(err)
	}
	f, err := os.OpenFile(cfg.DBPath, flags, 0644)
	if err != nil {
		if cfg.ReadOnly && os.IsNotExist(err) {
			return nil, fmt.Errorf("read-only pager requires existing database %q: %w", cfg.DBPath, err)
		}
		return nil, fmt.Errorf("open db file: %w", err)
	}

	p := &Pager{
		file:     f,
		pageSize: ps,
		path:     cfg.DBPath,
		walPath:  cfg.WALPath,
		readOnly: cfg.ReadOnly,
		freeMgr:  NewFreeManager(),
	}

	if isNew {
		sb := NewSuperblock(uint32(ps))
		if cfg.CompactIntegerRows {
			sb.FeatureFlags |= FeatureCompactIntegers
		}
		buf := MarshalSuperblock(sb, ps)
		if _, err := f.WriteAt(buf, 0); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("write superblock: %w", err)
		}
		if !cfg.ArtifactBuild {
			if err := f.Sync(); err != nil {
				_ = f.Close()
				return nil, err
			}
		}
		p.sb = sb
	} else {
		sb, err := p.readSuperblock()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		if cfg.CompactIntegerRows && sb.FeatureFlags&FeatureCompactIntegers == 0 {
			_ = f.Close()
			return nil, fmt.Errorf("compact integer rows require a new paged file or one already using this format")
		}
		p.sb = sb
		p.pageSize = int(sb.PageSize) // honour on-disk page size

		// Load free list.
		if sb.FreeListRoot != InvalidPageID {
			if err := p.freeMgr.LoadFromDisk(sb.FreeListRoot, p.readPageRaw); err != nil {
				_ = f.Close()
				return nil, fmt.Errorf("load freelist: %w", err)
			}
		}
	}

	maxCachePages := cfg.MaxCachePages
	if cfg.MaxCacheBytes > 0 {
		pages := max(int64(1), cfg.MaxCacheBytes/int64(p.pageSize))
		maxCachePages = int(min(pages, int64(^uint(0)>>1)))
	}
	p.pool = newPageBufferPool(maxCachePages, cfg.ReadOnly)
	if profile == IOProfileAuto {
		profile = detectIOProfile(f)
	}
	p.profile = profile
	p.limits = profileLimits(profile, p.pageSize, p.pool.maxPages)
	if cfg.ArtifactBuild && profile == IOProfileDefault {
		// Keep the original private builder batch for all stored page sizes.
		p.limits.writePages = 32
	}

	// A published immutable artifact has no active WAL. Refuse a non-empty
	// sidecar instead of opening recovery in writable mode or silently serving
	// data whose committed state is ambiguous.
	walPath := cfg.WALPath
	if walPath == "" {
		walPath = cfg.DBPath + ".wal"
	}
	p.walPath = walPath
	if cfg.ReadOnly || cfg.ArtifactBuild {
		if info, err := os.Stat(walPath); err == nil && info.Size() > WALFileHdrSize {
			_ = f.Close()
			return nil, fmt.Errorf("pager opened without recovery refuses active WAL %q", walPath)
		} else if err != nil && !os.IsNotExist(err) {
			_ = f.Close()
			return nil, err
		}
		return p, nil
	}
	wf, err := OpenWALFile(walPath, p.pageSize)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("open WAL file: %w", err)
	}
	p.wal = wf

	// If WAL has records, perform recovery before accepting new writes.
	if !isNew {
		if err := p.Recover(); err != nil {
			_ = wf.Close()
			_ = f.Close()
			return nil, fmt.Errorf("WAL recovery: %w", err)
		}
	}

	return p, nil
}

// CRC validation passes the buffer to the architecture-specific checksum
// code, so the common read buffer escapes even when declared as an array.
var superblockReadBuffers = sync.Pool{
	New: func() any { return new([DefaultPageSize]byte) },
}

func (p *Pager) readSuperblock() (*Superblock, error) {
	var buf []byte
	if p.pageSize <= DefaultPageSize {
		local := superblockReadBuffers.Get().(*[DefaultPageSize]byte)
		defer superblockReadBuffers.Put(local)
		buf = local[:p.pageSize]
	} else {
		buf = make([]byte, p.pageSize)
	}
	n, err := p.file.ReadAt(buf, 0)
	if err != nil && (n < MinPageSize || err != io.EOF) {
		return nil, fmt.Errorf("read superblock: %w", err)
	}

	// Bound the unverified size before reading the rest of page zero.
	// UnmarshalSuperblock checks the CRC over the complete stored page.
	size := int(binary.LittleEndian.Uint32(buf[sbPageSizeOff:]))
	if size < MinPageSize || size > MaxPageSize || size&(size-1) != 0 {
		return nil, fmt.Errorf("invalid stored page size %d", size)
	}
	if size <= n {
		return UnmarshalSuperblock(buf[:size])
	}
	if err != nil {
		return nil, fmt.Errorf("read superblock: %w", err)
	}
	page := make([]byte, size)
	copy(page, buf)
	if _, err := p.file.ReadAt(page[n:], int64(n)); err != nil {
		return nil, fmt.Errorf("read superblock: %w", err)
	}
	return UnmarshalSuperblock(page)
}

// readPageRaw reads a page directly from the database file (no cache).
func (p *Pager) readPageRaw(id PageID) ([]byte, error) {
	buf := make([]byte, p.pageSize)
	if err := p.readPageInto(id, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (p *Pager) readPageInto(id PageID, buf []byte) error {
	// Callers hold the pager lock when the private build can have a pending
	// run. Give readers their own buffer before the run is reused.
	if len(p.overflowRun) != 0 && id >= p.overflowFirst {
		page := uint64(id - p.overflowFirst)
		if page < uint64(len(p.overflowRun)/p.pageSize) {
			start := int(page) * p.pageSize
			copy(buf, p.overflowRun[start:start+p.pageSize])
			return VerifyPageCRC(buf)
		}
	}
	off := int64(id) * int64(p.pageSize)
	p.readCalls.Add(1)
	if _, err := p.file.ReadAt(buf, off); err != nil {
		return fmt.Errorf("read page %d: %w", id, err)
	}
	return VerifyPageCRC(buf)
}

// readContiguousPagesRaw reads a bounded physical run with one ReadAt call.
// It bypasses the buffer pool for immutable BLOB tails and read-only audits.
// The caller verifies each page it consumes, since the physical run can extend
// beyond the pages linked by the chain. The pager never retains scratch.
func (p *Pager) readContiguousPagesRaw(first PageID, count int, scratch []byte) ([]byte, error) {
	if count < 1 {
		return nil, fmt.Errorf("contiguous page count must be positive")
	}
	maxInt := int(^uint(0) >> 1)
	if count > maxInt/p.pageSize {
		return nil, fmt.Errorf("contiguous page read is too large: %d pages", count)
	}
	last := uint64(first) + uint64(count) - 1
	if last > uint64(^PageID(0)) {
		return nil, fmt.Errorf("contiguous page range starts at %d and exceeds page-id space", first)
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return nil, os.ErrClosed
	}
	size := count * p.pageSize
	buf := scratch
	if cap(buf) < size {
		buf = make([]byte, size)
	} else {
		buf = buf[:size]
	}
	off := int64(first) * int64(p.pageSize)
	p.cacheMisses.Add(int64(count))
	p.pageReads.Add(int64(count))
	p.readCalls.Add(1)
	if _, err := p.file.ReadAt(buf, off); err != nil {
		return nil, fmt.Errorf("read contiguous pages %d..%d: %w", first, PageID(last), err)
	}
	return buf, nil
}

// pageCached is a non-mutating cache-affinity hint. It is intentionally not a
// reservation: another lookup may evict the frame before the caller uses it,
// but the hint only chooses between two equivalent read paths.
func (p *Pager) pageCached(id PageID) bool {
	p.pool.mu.Lock()
	_, ok := p.pool.pages[id]
	p.pool.mu.Unlock()
	return ok
}

// cacheReadAheadLeaf uses spare read-only frames for verified leaves from
// a small index range. Never evict another page or compete with a reserved
// load. The caller continues reading its own window without taking a pin.
func (p *Pager) cacheReadAheadLeaf(id PageID, page []byte) {
	bp := p.pool
	bp.mu.Lock()
	defer bp.mu.Unlock()
	if !bp.readOnly || bp.closed || len(bp.pages) >= bp.maxPages || bp.pages[id] != nil || bp.transient[id] != nil {
		return
	}
	if _, loading := bp.loads[id]; loading {
		return
	}
	buf := takeReadOnlyPageBuffer(p.pageSize)
	copy(buf, page)
	bp.putReadOnly(&PageFrame{id: id, buf: buf})
}

// writePageRaw writes a page directly to the database file (no cache).
func (p *Pager) writePageRaw(id PageID, buf []byte) error {
	SetPageCRC(buf)
	off := int64(id) * int64(p.pageSize)
	if _, err := p.file.WriteAt(buf, off); err != nil {
		return fmt.Errorf("write page %d: %w", id, err)
	}
	return nil
}

// ── Public page I/O ───────────────────────────────────────────────────────

// ReadPage returns a page by ID. The bytes are valid until UnpinPage and
// must be treated as immutable when the pager is read-only.
func (p *Pager) ReadPage(id PageID) ([]byte, error) {
	return p.readPageWithRun(id, nil)
}

func (p *Pager) readPageWithRun(id PageID, run *overflowRunRead) ([]byte, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return nil, os.ErrClosed
	}
	return p.readPageCachedRun(id, run)
}

func (p *Pager) readPageCached(id PageID) ([]byte, error) {
	return p.readPageCachedRun(id, nil)
}

// A cold point lookup may read the entire overflow chain in one syscall.
// The normal first-page reservation still deduplicates loads, and makes a
// second read warm the remaining pages as usual. Extra pages stay private
// to this lookup and are verified only when linked by the chain.
const pointRunBytes = 128 << 10

var pointRuns = make(chan *[pointRunBytes]byte, 4)

type overflowRunRead struct {
	count int
	buf   *[pointRunBytes]byte
}

func (r *overflowRunRead) release() {
	if r.buf != nil {
		select {
		case pointRuns <- r.buf:
		default:
		}
		r.buf = nil
	}
}

// readHead is called with p.mu held and only by the owner of the cache miss.
func (r *overflowRunRead) readHead(p *Pager, id PageID, head []byte) error {
	if r == nil || uint64(id)+uint64(r.count)-1 > uint64(^PageID(0)) {
		return p.readPageInto(id, head)
	}
	select {
	case r.buf = <-pointRuns:
	default:
		r.buf = new([pointRunBytes]byte)
	}
	run := r.buf[:r.count*p.pageSize]
	p.readCalls.Add(1)
	if _, err := p.file.ReadAt(run, int64(id)*int64(p.pageSize)); err != nil {
		// Adjacent pages are speculative. A fragmented chain can cross EOF
		// in the physical run but still be entirely readable.
		r.release()
		return p.readPageInto(id, head)
	}
	p.cacheMisses.Add(int64(r.count - 1))
	p.pageReads.Add(int64(r.count - 1))
	copy(head, run[:p.pageSize])
	return VerifyPageCRC(head)
}

func (p *Pager) readPageCachedRun(id PageID, run *overflowRunRead) ([]byte, error) {
	p.pool.mu.Lock()
	if f, ok := p.pool.get(id); ok {
		f.pinned++
		p.pool.mu.Unlock()
		p.cacheHits.Add(1)
		return f.buf, nil
	}
	if f := p.pool.transient[id]; f != nil {
		f.pinned++
		p.pool.mu.Unlock()
		p.cacheHits.Add(1)
		return f.buf, nil
	}
	if loading, busy := p.pool.loads[id]; busy {
		if loading == nil {
			loading = &pageLoad{done: make(chan struct{})}
			p.pool.loads[id] = loading
		}
		loading.waiters++
		p.pool.mu.Unlock()
		<-loading.done
		if loading.err != nil {
			return nil, loading.err
		}
		p.cacheHits.Add(1)
		return loading.buf, nil
	}
	p.pool.loads[id] = nil
	// Refill a clean, unpinned frame directly, including non-default
	// page sizes. It stays detached from the cache throughout ReadAt.
	var f *PageFrame
	if p.readOnly && len(p.pool.pages) >= p.pool.maxPages {
		f = p.pool.evictOne()
	}
	p.pool.mu.Unlock()

	// Cache miss — read from file.
	p.cacheMisses.Add(1)
	p.pageReads.Add(1)
	if f == nil {
		f = &PageFrame{}
		if p.readOnly {
			f.buf = takeReadOnlyPageBuffer(p.pageSize)
		} else {
			f.buf = make([]byte, p.pageSize)
		}
	}
	buf := f.buf
	if err := run.readHead(p, id, buf); err != nil {
		if p.readOnly {
			recycleReadOnlyPageBuffer(buf)
		}
		p.finishPageLoad(id, nil, err)
		return nil, err
	}
	p.pool.mu.Lock()
	loading := p.pool.loads[id]
	f.id, f.pinned = id, 1
	if loading != nil {
		f.pinned += loading.waiters
	}
	if p.readOnly {
		p.pool.putReadOnly(f)
		p.finishPageLoadLocked(id, loading, buf, nil)
		p.pool.mu.Unlock()
		return buf, nil
	}
	// Another reader may have fetched this page while we were in ReadAt.
	// Use that canonical frame; otherwise its pin count and the LRU links
	// would diverge from the bytes returned to the caller.
	if existing, ok := p.pool.get(id); ok {
		existing.pinned += f.pinned
		p.finishPageLoadLocked(id, loading, existing.buf, nil)
		p.pool.mu.Unlock()
		return existing.buf, nil
	}
	p.pool.put(f)
	p.finishPageLoadLocked(id, loading, buf, nil)
	p.pool.mu.Unlock()
	return buf, nil
}

// finishPageLoad publishes the result of a cold read. It is split from the
// locked helper for the error path, where no buffer-pool mutation is pending.
func (p *Pager) finishPageLoad(id PageID, buf []byte, err error) {
	p.pool.mu.Lock()
	p.finishPageLoadLocked(id, p.pool.loads[id], buf, err)
	p.pool.mu.Unlock()
}

// finishPageLoadLocked must be called with p.pool.mu held. Channel close is
// the happens-before edge for all pageLoad fields observed by waiters.
func (p *Pager) finishPageLoadLocked(id PageID, loading *pageLoad, buf []byte, err error) {
	delete(p.pool.loads, id)
	if loading != nil {
		loading.buf = buf
		loading.err = err
		close(loading.done)
	}
}

// UnpinPage decrements the pin count.
func (p *Pager) UnpinPage(id PageID) {
	p.pool.mu.Lock()
	defer p.pool.mu.Unlock()
	p.pool.unpin(id)
}

// WAL images need a CRC before logging. Private builds keep dirty pages
// in the cache until writePageRaw seals them.
func (p *Pager) writeTreePage(txID TxID, id PageID, buf []byte) error {
	if p.wal != nil {
		SetPageCRC(buf)
	}
	return p.WritePage(txID, id, buf)
}

// WritePage caches a dirty page and logs its image for recoverable databases.
// The caller should have called BeginTx beforehand.
func (p *Pager) WritePage(txID TxID, id PageID, buf []byte) error {
	if p.readOnly {
		return fmt.Errorf("pager is read-only")
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	var lsn LSN
	if p.wal != nil {
		rec := &WALRecord{
			Type:   WALRecordPageImage,
			TxID:   txID,
			PageID: id,
			Data:   buf, // AppendRecord copies the image synchronously.
		}
		var err error
		lsn, err = p.wal.AppendRecord(rec)
		if err != nil {
			return fmt.Errorf("WAL write page %d: %w", id, err)
		}
	}

	// Update buffer pool.
	p.pool.mu.Lock()
	f, ok := p.pool.get(id)
	if !ok {
		f = &PageFrame{id: id, buf: make([]byte, p.pageSize)}
		p.pool.put(f)
	}
	// When the frame was already cached, the caller may have obtained buf via
	// ReadPage (which hands out the frame's own backing array) and mutated it
	// in place before calling WritePage with that same slice. In that case
	// f.buf and buf share a backing array and the copy is a full page-size
	// no-op. Detect that by comparing the address of each slice's first
	// element -- valid without unsafe -- rather than assuming aliasing from
	// ok alone: some call sites pass a freshly built buffer even for an
	// already-cached page id, and that case must still be copied.
	aliased := ok && len(f.buf) > 0 && len(buf) > 0 && &f.buf[0] == &buf[0]
	if !aliased {
		copy(f.buf, buf)
	}
	p.pool.markDirty(f)
	f.lsn = lsn
	p.pool.mu.Unlock()

	return nil
}

// ── Transaction management ────────────────────────────────────────────────

// BeginTx assigns a transaction ID and logs BEGIN when a WAL is present.
func (p *Pager) BeginTx() (TxID, error) {
	if p.readOnly {
		return 0, fmt.Errorf("pager is read-only")
	}
	p.mu.Lock()
	txID := p.sb.NextTxID
	p.sb.NextTxID++
	p.mu.Unlock()

	if p.wal == nil {
		return txID, nil
	}
	rec := &WALRecord{Type: WALRecordBegin, TxID: txID}
	if _, err := p.wal.AppendRecord(rec); err != nil {
		return 0, err
	}
	return txID, nil
}

// CommitTx writes a COMMIT record and fsyncs the WAL when present.
func (p *Pager) CommitTx(txID TxID) error {
	if p.readOnly {
		return fmt.Errorf("pager is read-only")
	}
	if p.wal == nil {
		return nil
	}
	rec := &WALRecord{Type: WALRecordCommit, TxID: txID}
	if _, err := p.wal.AppendRecord(rec); err != nil {
		return err
	}
	return p.wal.Sync()
}

// AbortTx writes an ABORT record when a WAL is present. An artifact builder
// must discard its entire private database after an aborted write.
func (p *Pager) AbortTx(txID TxID) error {
	if p.readOnly {
		return fmt.Errorf("pager is read-only")
	}
	if p.wal == nil {
		return nil
	}
	rec := &WALRecord{Type: WALRecordAbort, TxID: txID}
	_, err := p.wal.AppendRecord(rec)
	return err
}

// ── Page allocation ───────────────────────────────────────────────────────

// AllocPage allocates a new page (from the free-list or by extending the file).
// Returns the page ID and a zeroed buffer. The page is pinned in the cache.
func (p *Pager) AllocPage() (PageID, []byte) {
	if p.readOnly {
		return InvalidPageID, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.allocPageLocked(p.pool.maxPages)
}

// allocOrderedLeaf keeps a sequential build from filling the entire cache
// with leaves that will never be read again. Only unpublished artifacts
// can write out a run before commit. WAL transactions keep all dirty pages.
func (p *Pager) allocOrderedLeaf() (PageID, []byte, error) {
	if p.wal != nil || p.readOnly {
		id, buf := p.AllocPage()
		return id, buf, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	run := min(p.pool.maxPages, p.writeRunBytes()/p.pageSize)
	p.pool.mu.Lock()
	full := len(p.pool.dirty) >= run
	p.pool.mu.Unlock()
	if full {
		if err := p.flushArtifactOverflow(); err != nil {
			return InvalidPageID, nil, err
		}
		if err := p.flushDirtyPages(); err != nil {
			return InvalidPageID, nil, err
		}
	}
	// Leave room for the previous run and the hot paths of both trees.
	id, buf := p.allocPageLocked(min(2*run, p.pool.maxPages))
	return id, buf, nil
}

func (p *Pager) allocPageLocked(reuseAt int) (PageID, []byte) {
	pid := p.allocPageID()
	p.pool.mu.Lock()
	var frame *PageFrame
	if p.wal == nil && len(p.pool.pages) >= reuseAt {
		frame = p.pool.evictOne()
	}
	if frame == nil {
		frame = &PageFrame{buf: make([]byte, p.pageSize)}
	} else {
		clear(frame.buf)
	}
	*frame = PageFrame{id: pid, buf: frame.buf, pinned: 1}
	p.pool.put(frame)
	p.pool.mu.Unlock()
	return pid, frame.buf
}

// allocPageID reserves an ID while holding p.mu.
func (p *Pager) allocPageID() PageID {
	if id := p.freeMgr.Alloc(); id != InvalidPageID {
		return id
	}
	id := p.sb.NextPageID
	p.sb.NextPageID++
	p.sb.PageCount++
	return id
}

// FreePage marks a page as free for reuse.
func (p *Pager) FreePage(pid PageID) {
	if p.readOnly {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.freeMgr.Free(pid)
	p.pool.mu.Lock()
	p.pool.remove(pid)
	p.pool.mu.Unlock()
}

// freeOldFreeListChain walks the old free-list chain and adds those pages
// to the FreeManager so they can be reused. Must be called with p.mu held.
func (p *Pager) freeOldFreeListChain(head PageID) {
	pid := head
	for pid != InvalidPageID {
		buf, err := p.readPageRaw(pid)
		if err != nil {
			break
		}
		fl := WrapFreeListPage(buf)
		next := fl.NextFreeList()
		p.freeMgr.Free(pid)
		pid = next
	}
}

// ── Checkpoint ────────────────────────────────────────────────────────────

// Checkpoint flushes dirty pages and writes the updated superblock. With a
// WAL, it also syncs the database file and truncates the log.
func (p *Pager) Checkpoint() error {
	if p.readOnly {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	var lsn LSN
	if p.wal != nil {
		rec := &WALRecord{Type: WALRecordCheckpoint}
		var err error
		lsn, err = p.wal.AppendRecord(rec)
		if err != nil {
			return err
		}
		if err := p.wal.Sync(); err != nil {
			return err
		}
	}

	if err := p.flushArtifactOverflow(); err != nil {
		return err
	}
	if err := p.flushDirtyPages(); err != nil {
		return err
	}

	// Keep the published chain while the free set is unchanged. Rebuilding
	// it appends metadata pages so the previous superblock can still read it.
	if p.freeMgr.changed {
		p.freeOldFreeListChain(p.sb.FreeListRoot)
		flHead, flPages := p.freeMgr.FlushToDisk(p.pageSize, func() (PageID, []byte) {
			pid := p.sb.NextPageID
			p.sb.NextPageID++
			p.sb.PageCount++
			return pid, make([]byte, p.pageSize)
		})
		for _, fb := range flPages {
			pid := PageID(binary.LittleEndian.Uint32(fb[4:8]))
			if err := p.writePageRaw(pid, fb); err != nil {
				return fmt.Errorf("checkpoint freelist page: %w", err)
			}
		}
		p.sb.FreeListRoot = flHead
	}

	// Update superblock.
	p.sb.CheckpointLSN = lsn
	// The previous run has been written synchronously. Reuse its first
	// page for the superblock. writePageRaw seals the CRC.
	if cap(p.checkpointBuf) < p.pageSize {
		p.checkpointBuf = make([]byte, p.pageSize)
	}
	sbBuf := p.checkpointBuf[:p.pageSize]
	clear(sbBuf)
	marshalSuperblockInto(p.sb, sbBuf)
	if err := p.writePageRaw(0, sbBuf); err != nil {
		return fmt.Errorf("checkpoint superblock: %w", err)
	}

	// A private artifact is synced once at Close. A recoverable database
	// must sync the main file before it can discard any log records.
	if p.wal != nil {
		if err := p.file.Sync(); err != nil {
			return err
		}
	}
	p.freeMgr.changed = false
	if p.wal != nil {
		if err := p.wal.Truncate(); err != nil {
			return err
		}
	}
	p.trimCheckpointCache()
	return nil
}

// trimCheckpointCache releases excess frames that had to stay resident while
// dirty. Scan from the LRU end once so older pinned pages do not make a large
// trim repeatedly scan the same frames. The caller holds p.mu.
func (p *Pager) trimCheckpointCache() {
	p.pool.mu.Lock()
	defer p.pool.mu.Unlock()
	for frame := p.pool.tail; frame != nil && len(p.pool.pages) > p.pool.maxPages; {
		prev := frame.prev
		if frame.pinned == 0 && !frame.dirty {
			p.pool.remove(frame.id)
		}
		frame = prev
	}
}

// flushDirtyPages is called with p.mu held and any WAL already synced.
// Write in file order without touching clean gaps. Mark a run clean only
// after its entire write succeeds, so a failed run remains eligible for retry.
func (p *Pager) flushDirtyPages() error {
	p.pool.mu.Lock()
	defer p.pool.mu.Unlock()
	if len(p.pool.dirty) == 0 {
		return nil
	}
	maxRunPages := p.writeRunBytes() / p.pageSize
	var local [32]PageID
	ids := local[:0]
	if len(p.pool.dirty) > len(local) {
		ids = make([]PageID, 0, len(p.pool.dirty))
	}
	for id := range p.pool.dirty {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for len(ids) != 0 {
		n := 1
		for n < min(len(ids), maxRunPages) && ids[n]-ids[n-1] == 1 {
			n++
		}
		first := ids[0]
		p.checkpointWrites.Add(1)
		if n == 1 {
			if err := p.writePageRaw(first, p.pool.dirty[first].buf); err != nil {
				return fmt.Errorf("checkpoint flush page %d: %w", first, err)
			}
		} else {
			size := n * p.pageSize
			if cap(p.checkpointBuf) < size {
				growth := min(2*cap(p.checkpointBuf), maxRunPages*p.pageSize)
				p.checkpointBuf = make([]byte, max(size, growth))
			}
			buf := p.checkpointBuf[:size]
			for i, id := range ids[:n] {
				page := p.pool.dirty[id].buf
				SetPageCRC(page)
				copy(buf[i*p.pageSize:], page)
			}
			if _, err := p.file.WriteAt(buf, int64(first)*int64(p.pageSize)); err != nil {
				return fmt.Errorf("checkpoint flush pages %d..%d: %w", first, ids[n-1], err)
			}
		}
		for _, id := range ids[:n] {
			p.pool.markClean(p.pool.dirty[id])
		}
		ids = ids[n:]
	}
	return nil
}

// ── Superblock access ─────────────────────────────────────────────────────

// Superblock returns a copy of the current superblock.
func (p *Pager) Superblock() Superblock {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return *p.sb
}

// UpdateSuperblock updates the in-memory superblock fields. It does NOT
// write to disk. Use Checkpoint for that.
func (p *Pager) UpdateSuperblock(fn func(sb *Superblock)) {
	if p.readOnly {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fn(p.sb)
}

// PageSize returns the configured page size.
func (p *Pager) PageSize() int { return p.pageSize }

// PagerCacheStats reports the physical-read and bounded-cache state. The
// counters are deliberately process-local: they describe this open snapshot,
// not a persisted database property.
type PagerCacheStats struct {
	ReadCalls        int64
	CheckpointWrites int64
	PageReads        int64
	CacheHits        int64
	CacheMisses      int64
	CachedPages      int
	PinnedPages      int
	TransientPages   int
	TransientFrames  int
	MaxPages         int
}

// CacheStats returns a snapshot of the pager's in-memory page cache.
func (p *Pager) CacheStats() PagerCacheStats {
	p.pool.mu.Lock()
	cached := len(p.pool.pages)
	pinned := 0
	for _, frame := range p.pool.pages {
		if frame.pinned > 0 {
			pinned++
		}
	}
	transientFrames := 0
	for _, frame := range p.pool.transient {
		transientFrames += frame.pinned
	}
	maxPages := p.pool.maxPages
	transientPages := len(p.pool.transient)
	p.pool.mu.Unlock()
	return PagerCacheStats{
		ReadCalls:        p.readCalls.Load(),
		CheckpointWrites: p.checkpointWrites.Load(),
		PageReads:        p.pageReads.Load(),
		CacheHits:        p.cacheHits.Load(),
		CacheMisses:      p.cacheMisses.Load(),
		CachedPages:      cached,
		PinnedPages:      pinned,
		TransientPages:   transientPages,
		TransientFrames:  transientFrames,
		MaxPages:         maxPages,
	}
}

// ── Close ─────────────────────────────────────────────────────────────────

// Close performs a final checkpoint and closes all files.
func (p *Pager) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	if p.readOnly {
		p.pool.mu.Lock()
		p.pool.closed = true
		for id, frame := range p.pool.pages {
			if frame.pinned == 0 {
				p.pool.remove(id)
			}
		}
		p.pool.mu.Unlock()
	}
	p.mu.Unlock()

	// Final checkpoint to ensure all data is on disk.
	err := p.Checkpoint()
	if p.wal != nil {
		err = errors.Join(err, p.wal.Close())
	} else if !p.readOnly && err == nil {
		err = p.file.Sync()
	}
	return errors.Join(err, p.file.Close())
}

// Path returns the database file path.
func (p *Pager) Path() string { return p.path }

// FileInfo reports the opened database file, even if its path was replaced.
func (p *Pager) FileInfo() (os.FileInfo, error) { return p.file.Stat() }

// WALPath returns the WAL file path.
func (p *Pager) WALPath() string { return p.walPath }
