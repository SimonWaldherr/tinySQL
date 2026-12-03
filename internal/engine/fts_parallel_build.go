package engine

import (
	"math"
	"runtime"
	"slices"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// A cold FTS build tokenizes every searched cell of the table, which made the
// first hybrid-retrieval query after startup (or after any UPDATE/DELETE)
// the slowest one by far. ftsBuildFreshParallel splits that work by row
// range. Below ftsParallelBuildMinRows the sequential build in
// ftsExtendPersistent finishes before extra workers would pay for
// themselves.
const (
	ftsParallelBuildMinRows   = 2048
	ftsParallelBuildChunkRows = 1024

	ftsPackedTermCountBits = 8
	ftsPackedTermMaxCount  = 1<<ftsPackedTermCountBits - 1
	ftsPackedTermMaxIDs    = 1 << (31 - ftsPackedTermCountBits)
	ftsPackedTermMinTokens = 64
)

func ftsBuildWorkerCount(rows int) int {
	if rows < ftsParallelBuildMinRows {
		return 1
	}
	workers := runtime.GOMAXPROCS(0)
	if maxByRows := rows / ftsParallelBuildChunkRows; workers > maxByRows {
		workers = maxByRows
	}
	if workers < 2 {
		return 1
	}
	return workers
}

// ftsBuildChunk is one worker's share of a parallel build: rows [lo, hi)
// tokenized against a chunk-local dictionary.
type ftsBuildChunk struct {
	lo, hi int
	// names orders chunk-local term IDs by first appearance. remap translates
	// them to the index's global IDs.
	names []string
	remap []int32
	// Only one token buffer is populated. A worker promotes its staging when
	// its local vocabulary outgrows uint16. The index always keeps int32 IDs.
	tokens     []uint16
	wideTokens []int32
	// rowTokens/rowTerms are each row's token and distinct-term counts.
	rowTokens []int32
	rowTerms  []int32
	// tokenStart/termStart are the chunk's offsets in the index arenas.
	tokenStart, termStart int
	numDocs, totalLen     int
	panicked              any
	didPanic              bool
}

func (c *ftsBuildChunk) tokenize(rows [][]any, cols []int) {
	dict := make(map[string]int32)
	var lastRow []uint16
	var stamp uint16
	c.rowTokens = make([]int32, c.hi-c.lo)
	c.rowTerms = make([]int32, len(c.rowTokens))
	for ri := c.lo; ri < c.hi; ri++ {
		var distinct int32
		before := len(c.tokens) + len(c.wideTokens)
		stamp++
		if stamp == 0 {
			// Zero denotes a term absent from the current stamp cycle.
			clear(lastRow)
			stamp = 1
		}
		ftsVisitRowTokens(rows[ri], cols, func(term string) {
			id, ok := dict[term]
			if !ok {
				id = int32(len(c.names))
				dict[term] = id
				c.names = append(c.names, term)
				lastRow = append(lastRow, 0)
			}
			if lastRow[id] != stamp {
				distinct++
			}
			lastRow[id] = stamp
			if c.wideTokens == nil && id <= math.MaxUint16 {
				c.tokens = append(c.tokens, uint16(id))
			} else {
				c.appendWideToken(id)
			}
		})
		tokens := len(c.tokens) + len(c.wideTokens) - before
		c.rowTokens[ri-c.lo] = int32(tokens)
		c.rowTerms[ri-c.lo] = distinct
		c.totalLen += tokens
		// Extrapolate the chunk's arena from its first rows, as the
		// sequential build does, instead of growing it by repeated doubling.
		if ri-c.lo+1 == ftsArenaEstimateAfter {
			perRow := c.totalLen/ftsArenaEstimateAfter + 1
			want := perRow * (c.hi - c.lo) * 5 / 4
			if c.wideTokens != nil {
				c.wideTokens = ftsReserve(c.wideTokens, want)
			} else {
				c.tokens = slices.Grow(c.tokens, max(0, want-len(c.tokens)))
			}
		}
	}
}

func (c *ftsBuildChunk) appendWideToken(id int32) {
	if c.wideTokens == nil {
		c.wideTokens = make([]int32, len(c.tokens), max(cap(c.tokens), len(c.tokens)+1))
		for i, token := range c.tokens {
			c.wideTokens[i] = int32(token)
		}
		c.tokens = nil
	}
	c.wideTokens = append(c.wideTokens, id)
}

func ftsPackableTermRun(tokens int32) bool {
	return tokens >= ftsPackedTermMinTokens && tokens <= ftsPackedTermMaxCount
}

// Pack distinct ID/count pairs into one row of sorting scratch. The low byte
// holds the frequency, preserving the global ID order of the packed words.
func ftsPackChunkTermRun[Token uint16 | int32](row []Token, remap, out, unique []int32, frequencies []uint8) []int32 {
	for i, local := range row {
		out[i] = remap[local]
		if frequencies[local] == 0 {
			unique = append(unique, int32(local))
		}
		frequencies[local]++
	}
	for i, local := range unique {
		unique[i] = (remap[local] << ftsPackedTermCountBits) | int32(frequencies[local])
		frequencies[local] = 0
	}
	slices.Sort(unique)
	return unique
}

// ftsIndexChunk writes original global IDs to the token arena, then writes
// sorted terms and frequencies using one row of scratch. Each worker owns
// separate regions in all three arenas, sized from tokenization.
func ftsIndexChunk[Token uint16 | int32](c *ftsBuildChunk, tokens []Token, index *storage.FTSIndex, packableIDs bool) {
	var rowScratch [256]int32
	scratch := rowScratch[:0]
	var frequencies []uint8
	if packableIDs && len(tokens) >= len(c.rowTokens)*ftsPackedTermMinTokens && len(c.remap) <= len(tokens)/4 {
		frequencies = make([]uint8, len(c.remap))
	}
	tokenPos, termPos := c.tokenStart, c.termStart
	pos := 0
	for r, n := range c.rowTokens {
		if n == 0 {
			continue
		}
		row := tokens[pos : pos+int(n)]
		pos += int(n)
		out := index.DocTokenIDs[tokenPos : tokenPos+int(n)]
		index.Docs[c.lo+r] = storage.FTSDocument{
			TermStart: int32(termPos), TermCount: c.rowTerms[r],
			TokenStart: int32(tokenPos), TokenCount: n,
			DocLen: float64(n), Valid: true,
		}
		c.numDocs++
		if frequencies != nil && ftsPackableTermRun(n) {
			for _, packed := range ftsPackChunkTermRun(row, c.remap, out, scratch[:0], frequencies) {
				index.DocTermIDs[termPos] = packed >> ftsPackedTermCountBits
				index.DocTermCounts[termPos] = packed & ftsPackedTermMaxCount
				termPos++
			}
		} else {
			scratch = slices.Grow(scratch[:0], len(row))
			sorted := scratch[:len(row)]
			for i, local := range row {
				id := c.remap[local]
				out[i], sorted[i] = id, id
			}
			slices.Sort(sorted)
			for i := 0; i < len(sorted); {
				j := i + 1
				for j < len(sorted) && sorted[j] == sorted[i] {
					j++
				}
				index.DocTermIDs[termPos] = sorted[i]
				index.DocTermCounts[termPos] = int32(j - i)
				termPos++
				i = j
			}
		}
		tokenPos += int(n)
	}
	c.tokens, c.wideTokens = nil, nil
}

// ftsRunChunks uses the caller for one chunk and starts workers for the rest.
// It waits for every worker before re-raising a panic on the caller, where the
// executor's own recovery can see it.
func ftsRunChunks(chunks []ftsBuildChunk, fn func(*ftsBuildChunk)) {
	if len(chunks) <= 1 {
		if len(chunks) == 1 {
			fn(&chunks[0])
		}
		return
	}
	run := func(c *ftsBuildChunk) {
		defer func() {
			if r := recover(); r != nil {
				c.panicked, c.didPanic = r, true
			}
		}()
		fn(c)
	}
	var wg sync.WaitGroup
	wg.Add(len(chunks) - 1)
	for i := range chunks[:len(chunks)-1] {
		go func(c *ftsBuildChunk) {
			defer wg.Done()
			run(c)
		}(&chunks[i])
	}
	run(&chunks[len(chunks)-1])
	wg.Wait()
	for i := range chunks {
		if chunks[i].didPanic {
			panic(chunks[i].panicked)
		}
	}
}

// ftsBuildFreshParallel is the packed (fresh, bulk) branch of
// ftsExtendPersistent run across workers. It produces exactly the index the
// sequential loop does: a term's global ID is its order of first appearance
// in row order, and assigning IDs chunk by chunk, each chunk in its own
// first-appearance order, yields that same order, because every term first
// appears in the earliest chunk containing it. Everything after the ID
// assignment is per row and therefore independent of the partitioning, and
// each chunk writes straight into its own region of the index arenas.
//
// index must be empty, with its maps allocated and Docs sized to the table,
// as ftsExtendPersistent arranges before choosing the packed path.
func ftsBuildFreshParallel(table *storage.Table, cols []int, index *storage.FTSIndex, workers int) {
	rows := table.Rows
	chunks := make([]ftsBuildChunk, workers)
	per := (len(rows) + workers - 1) / workers
	for w := range chunks {
		lo := min(w*per, len(rows))
		chunks[w].lo, chunks[w].hi = lo, min(lo+per, len(rows))
	}
	ftsRunChunks(chunks, func(c *ftsBuildChunk) { c.tokenize(rows, cols) })

	var termNames []string
	totalTokens := 0
	for w := range chunks {
		c := &chunks[w]
		c.remap = make([]int32, len(c.names))
		for local, term := range c.names {
			id, ok := index.TermIDs[term]
			if !ok {
				id = int32(len(termNames))
				index.TermIDs[term] = id
				termNames = append(termNames, term)
			}
			c.remap[local] = id
		}
		c.names = nil
		c.tokenStart = totalTokens
		totalTokens += c.totalLen
	}
	// Same headroom the sequential build reserves, so the first append-only
	// extension does not immediately copy the arenas. Empty arenas stay nil,
	// as they do there.
	if totalTokens > 0 {
		index.DocTokenIDs = make([]int32, totalTokens, totalTokens+totalTokens/4)
	}
	totalTerms := 0
	for w := range chunks {
		chunks[w].termStart = totalTerms
		for _, n := range chunks[w].rowTerms {
			totalTerms += int(n)
		}
	}
	if totalTerms > 0 {
		index.DocTermIDs = make([]int32, totalTerms, totalTerms+totalTerms/4)
		index.DocTermCounts = make([]int32, totalTerms, totalTerms+totalTerms/4)
	}
	packableIDs := len(termNames) <= ftsPackedTermMaxIDs
	ftsRunChunks(chunks, func(c *ftsBuildChunk) {
		if c.wideTokens != nil {
			ftsIndexChunk(c, c.wideTokens, index, packableIDs)
		} else {
			ftsIndexChunk(c, c.tokens, index, packableIDs)
		}
	})

	// Token counts are integers, so summing per chunk is exact and matches
	// the sequential per-row accumulation.
	for w := range chunks {
		index.NumDocs += chunks[w].numDocs
	}
	index.TotalDocLen = float64(totalTokens)
	if index.NumDocs > 0 {
		index.AvgDocLen = index.TotalDocLen / float64(index.NumDocs)
	}
	postingSizes := make([]int, len(termNames))
	for _, id := range index.DocTermIDs {
		postingSizes[id]++
	}
	ftsBuildPackedPostings(index, termNames, postingSizes)
}
