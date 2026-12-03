package engine

import (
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
	// dict and names map chunk-local term IDs, in order of first appearance
	// within the chunk; remap translates them to the index's global IDs.
	dict  map[string]int32
	names []string
	remap []int32
	// tokens holds every row's token IDs back to back: chunk-local IDs after
	// tokenize, then sorted global IDs or packed ID/count pairs after index.
	// rowTokens/rowTerms are each row's token and distinct-term counts.
	tokens    []int32
	rowTokens []int32
	rowTerms  []int32
	packTerms bool
	// tokenStart/termStart are the chunk's offsets in the index arenas.
	tokenStart, termStart int
	numDocs, totalLen     int
	panicked              any
	didPanic              bool
}

func (c *ftsBuildChunk) tokenize(rows [][]any, cols []int) {
	c.dict = make(map[string]int32)
	c.rowTokens = make([]int32, c.hi-c.lo)
	for ri := c.lo; ri < c.hi; ri++ {
		before := len(c.tokens)
		ftsVisitRowTokens(rows[ri], cols, func(term string) {
			id, ok := c.dict[term]
			if !ok {
				id = int32(len(c.names))
				c.dict[term] = id
				c.names = append(c.names, term)
			}
			c.tokens = append(c.tokens, id)
		})
		c.rowTokens[ri-c.lo] = int32(len(c.tokens) - before)
		// Extrapolate the chunk's arena from its first rows, as the
		// sequential build does, instead of growing it by repeated doubling.
		if ri-c.lo+1 == ftsArenaEstimateAfter {
			perRow := len(c.tokens)/ftsArenaEstimateAfter + 1
			c.tokens = ftsReserve(c.tokens, perRow*(c.hi-c.lo)*5/4)
		}
	}
}

func ftsPackableTermRun(tokens int32) bool {
	return tokens >= ftsPackedTermMinTokens && tokens <= ftsPackedTermMaxCount
}

// index writes the original global token IDs to the index and sorts term IDs
// in its private buffer. Larger runs can count duplicate IDs before sorting.
func (c *ftsBuildChunk) index(docTokens []int32, packableIDs bool) {
	c.rowTerms = make([]int32, len(c.rowTokens))
	out := docTokens[c.tokenStart : c.tokenStart+len(c.tokens)]
	var frequencies []uint8
	if packableIDs && len(c.tokens) >= len(c.rowTokens)*ftsPackedTermMinTokens && len(c.remap) <= len(c.tokens)/4 {
		c.packTerms = true
		frequencies = make([]uint8, len(c.remap))
	}
	pos := 0
	for r, n := range c.rowTokens {
		row := c.tokens[pos : pos+int(n)]
		if c.packTerms && ftsPackableTermRun(n) {
			c.rowTerms[r] = c.indexPackedTermRun(row, out[pos:pos+int(n)], frequencies)
			pos += int(n)
			continue
		}
		for i, local := range row {
			id := c.remap[local]
			out[pos+i] = id
			row[i] = id
		}
		pos += int(n)
		slices.Sort(row)
		distinct := int32(0)
		for i := range row {
			if i == 0 || row[i] != row[i-1] {
				distinct++
			}
		}
		c.rowTerms[r] = distinct
	}
}

// Reuse the consumed prefix of row for distinct local IDs. The low byte can
// hold this row's frequency, leaving 23 bits for a global ID in an int32.
// The packed words sort in the same order as the global IDs.
func (c *ftsBuildChunk) indexPackedTermRun(row, out []int32, frequencies []uint8) int32 {
	unique := row[:0]
	for i, local := range row {
		out[i] = c.remap[local]
		if frequencies[local] == 0 {
			unique = append(unique, local)
		}
		frequencies[local]++
	}
	for i, local := range unique {
		unique[i] = (c.remap[local] << ftsPackedTermCountBits) | int32(frequencies[local])
		frequencies[local] = 0
	}
	slices.Sort(unique)
	return int32(len(unique))
}

// terms writes each row's sorted IDs and counts into the chunk's slice of the
// term arenas and fills its rows' document entries.
func (c *ftsBuildChunk) terms(index *storage.FTSIndex) {
	tokenPos, termPos := c.tokenStart, c.termStart
	pos := 0
	for r, n := range c.rowTokens {
		row := c.tokens[pos : pos+int(n)]
		pos += int(n)
		if n > 0 {
			index.Docs[c.lo+r] = storage.FTSDocument{
				TermStart: int32(termPos), TermCount: c.rowTerms[r],
				TokenStart: int32(tokenPos), TokenCount: n,
				DocLen: float64(n), Valid: true,
			}
			c.numDocs++
			c.totalLen += int(n)
		}
		if c.packTerms && ftsPackableTermRun(n) {
			for _, packed := range row[:c.rowTerms[r]] {
				index.DocTermIDs[termPos] = packed >> ftsPackedTermCountBits
				index.DocTermCounts[termPos] = packed & ftsPackedTermMaxCount
				termPos++
			}
		} else {
			for i := 0; i < len(row); {
				j := i + 1
				for j < len(row) && row[j] == row[i] {
					j++
				}
				index.DocTermIDs[termPos] = row[i]
				index.DocTermCounts[termPos] = int32(j - i)
				termPos++
				i = j
			}
		}
		tokenPos += int(n)
	}
	c.tokens = nil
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
		c.dict, c.names = nil, nil
		c.tokenStart = totalTokens
		totalTokens += len(c.tokens)
	}
	// Same headroom the sequential build reserves, so the first append-only
	// extension does not immediately copy the arenas. Empty arenas stay nil,
	// as they do there.
	if totalTokens > 0 {
		index.DocTokenIDs = make([]int32, totalTokens, totalTokens+totalTokens/4)
	}
	packableIDs := len(termNames) <= ftsPackedTermMaxIDs
	ftsRunChunks(chunks, func(c *ftsBuildChunk) { c.index(index.DocTokenIDs, packableIDs) })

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
	ftsRunChunks(chunks, func(c *ftsBuildChunk) { c.terms(index) })

	// Token counts are integers, so summing per chunk is exact and matches
	// the sequential per-row accumulation.
	totalLen := 0
	for w := range chunks {
		index.NumDocs += chunks[w].numDocs
		totalLen += chunks[w].totalLen
	}
	index.TotalDocLen = float64(totalLen)
	if index.NumDocs > 0 {
		index.AvgDocLen = index.TotalDocLen / float64(index.NumDocs)
	}
	postingSizes := make([]int, len(termNames))
	for _, id := range index.DocTermIDs {
		postingSizes[id]++
	}
	ftsBuildPackedPostings(index, termNames, postingSizes)
}
