package engine

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// FTS5_SEARCH indexes explicit columns of an ordinary table. No external
// content table, surrogate rowid or trigger synchronization is needed.
type fts5SearchFunc struct{ filtered bool }

func init() {
	RegisterTableFunc(&fts5SearchFunc{})
	RegisterTableFunc(&fts5SearchFunc{filtered: true})
}

func (f *fts5SearchFunc) Name() string {
	if f.filtered {
		return "FTS5_SEARCH_FILTERED"
	}
	return "FTS5_SEARCH"
}

func (f *fts5SearchFunc) ValidateArgs(args []Expr) error {
	if f.filtered && len(args) < 5 {
		return fmt.Errorf("expected (table, query, k, options_json, column [, columns...])")
	}
	if len(args) < 4 {
		return fmt.Errorf("expected (table, query, k, column [, columns...])")
	}
	return nil
}

func (f *fts5SearchFunc) Execute(ctx context.Context, args []Expr, env ExecEnv, row Row) (*ResultSet, error) {
	table, hits, err := f.searchCandidates(ctx, args, env, row)
	if err != nil {
		return nil, err
	}
	return materializeFTSCandidates(table, hits), nil
}

func (f *fts5SearchFunc) searchCandidates(ctx context.Context, args []Expr, env ExecEnv, row Row) (*storage.Table, []ftsScored, error) {
	if err := f.ValidateArgs(args); err != nil {
		return nil, nil, err
	}
	name, err := ragRequiredStringArg(env, args[0], row, f.Name(), "table")
	if err != nil {
		return nil, nil, err
	}
	query, err := ragRequiredStringArg(env, args[1], row, f.Name(), "query")
	if err != nil {
		return nil, nil, err
	}
	expr, err := parseFTS5(query)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", f.Name(), err)
	}
	v, err := evalExpr(env, args[2], row)
	if err != nil {
		return nil, nil, err
	}
	k, err := toInt(v)
	if err != nil || k <= 0 {
		return nil, nil, fmt.Errorf("%s: k must be positive", f.Name())
	}
	table, tenant, err := ragGetSourceTable(env, name)
	if err != nil {
		return nil, nil, err
	}
	args = args[3:]
	var filter *ragRowFilter
	if f.filtered {
		opts, err := ragOptionsArg(env, args[0], row, f.Name())
		if err != nil {
			return nil, nil, err
		}
		if opts.PreFilter == nil {
			return nil, nil, fmt.Errorf("%s: options_json requires pre_filter", f.Name())
		}
		filter, err = ragBuildRowFilterContext(ctx, tenant, table, opts.PreFilter)
		if err != nil {
			return nil, nil, err
		}
		args = args[1:]
	}
	cols := make([]int, 0, len(args))
	for _, arg := range args {
		col, err := ragRequiredStringArg(env, arg, row, f.Name(), "column")
		if err != nil {
			return nil, nil, err
		}
		idx, err := table.ColIndex(col)
		if err != nil {
			return nil, nil, err
		}
		if slices.Contains(cols, idx) {
			return nil, nil, fmt.Errorf("%s: duplicate column %q", f.Name(), col)
		}
		cols = append(cols, idx)
	}
	if filter.empty() {
		return table, nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	cache := ftsUnicode.docCache(tenant, table, ftsColsCacheKey(cols), cols)
	hits, err := fts5TopK(ctx, &cache, cols, expr, k, filter)
	return table, hits, err
}

// Resolve prefixes once per index generation, even for changing queries.
func (cache *ftsDocCacheEntry) prefixTerms(prefix string) []string {
	m := cache.metadata
	m.lexiconOnce.Do(func() {
		terms := make([]string, 0, len(cache.postings))
		for term, rows := range cache.postings {
			if len(rows) > 0 {
				terms = append(terms, term)
			}
		}
		slices.Sort(terms)
		m.lexicon = terms
	})
	lo, _ := slices.BinarySearch(m.lexicon, prefix)
	// Every indexed token is valid UTF-8, so 0xff sorts above any suffix.
	hi, _ := slices.BinarySearch(m.lexicon, prefix+"\xff")
	return m.lexicon[lo:hi]
}

type fts5Corpus struct {
	ctx    context.Context
	cache  *ftsDocCacheEntry
	cols   []int
	filter *ragRowFilter
	n      int
	avg    float64
}

func fts5TopK(ctx context.Context, cache *ftsDocCacheEntry, cols []int, expr *fts5Expr, k int, filter *ragRowFilter) ([]ftsScored, error) {
	c := fts5Corpus{ctx: ctx, cache: cache, cols: cols, filter: filter, n: len(cache.docs)}
	// SQLite includes empty documents. A pre-filter restricts both hits and
	// statistics, so other tenants' documents cannot alter the ranking.
	total := cache.avgDocLen * float64(cache.numDocs)
	if filter != nil {
		total = 0
		c.n = len(filter.rows)
		for _, i := range filter.rows {
			total += float64(cache.docs[i].TokenCount)
		}
	}
	if total == 0 {
		return nil, nil
	}
	c.avg = total / float64(c.n)
	if filter == nil && expr.op == "OR" && expr.left.exactTerm() && expr.right.exactTerm() {
		return c.rankTermUnion(expr.left, expr.right, k)
	}
	rows, err := c.bind(expr)
	if err != nil {
		return nil, err
	}
	heap := make(ftsScoredHeap, 0, min(k, len(rows)))
	// Only an exact, unrestricted term shares the native posting blocks.
	// Keep FTS5's IDF and its average over all rows, including empty ones.
	if filter == nil && expr.exactTerm() && len(rows) > storage.FTSPostingBlockSize && k > 0 {
		term := expr.words[0]
		scoring := *cache
		scoring.avgDocLen = c.avg
		if err := ftsTermPostingTopK(ctx, &scoring, term, cache.termIDs[term], expr.idf, k, &heap, nil, nil); err != nil {
			return nil, err
		}
		return ftsTopKFromHeap(&heap, k), nil
	}
	for i, r := range rows {
		if i&1023 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		norm := ftsLengthNorm(float64(cache.docs[r].TokenCount) / c.avg)
		ftsPushTopK(&heap, int(r), expr.score(r, norm), k)
	}
	return ftsTopKFromHeap(&heap, k), nil
}

func (e *fts5Expr) exactTerm() bool {
	return e.op == "" && len(e.words) == 1 && !e.prefix
}

// Merge two posting streams directly into the top-k heap. Each term keeps
// its own document frequency. A document present on both sides is scored
// once, with the sum of the two contributions in expression order.
func (c *fts5Corpus) rankTermUnion(left, right *fts5Expr, k int) ([]ftsScored, error) {
	a, err := c.bind(left)
	if err != nil {
		return nil, err
	}
	b, err := c.bind(right)
	if err != nil {
		return nil, err
	}
	heap := make(ftsScoredHeap, 0, min(k, len(a)+len(b)))
	i, j := 0, 0
	for visited := 0; i < len(a) || j < len(b); visited++ {
		if visited&1023 == 0 && c.ctx.Err() != nil {
			return nil, c.ctx.Err()
		}
		var row int32
		if j == len(b) || i < len(a) && a[i] < b[j] {
			row = a[i]
		} else {
			row = b[j]
		}
		norm := ftsLengthNorm(float64(c.cache.docs[row].TokenCount) / c.avg)
		var score float64
		if i < len(a) && a[i] == row {
			score = float64(left.termScore(i, norm))
			i++
		}
		if j < len(b) && b[j] == row {
			// Round each contribution before addition, as the recursive
			// scorer does. Fused multiply-add can otherwise change a tie.
			score += float64(right.termScore(j, norm))
			j++
		}
		ftsPushTopK(&heap, int(row), score, k)
	}
	return ftsTopKFromHeap(&heap, k), nil
}

func (c *fts5Corpus) bind(e *fts5Expr) ([]int32, error) {
	if err := c.ctx.Err(); err != nil {
		return nil, err
	}
	if e.op != "" {
		l, err := c.bind(e.left)
		if err != nil || e.op == "AND" && len(l) == 0 {
			return nil, err
		}
		r, err := c.bind(e.right)
		if err != nil {
			return nil, err
		}
		if e.op == "AND" {
			return ftsIntersect(l, r), nil
		}
		return ftsUnion(l, r), nil
	}
	terms := e.words[:1]
	if e.prefix && len(e.words) == 1 {
		// In a narrow viewport the selected documents can be cheaper to
		// examine than the entire matching vocabulary and its postings.
		if c.filter != nil && c.n <= len(c.cache.docs)/64 {
			for i, r := range c.filter.rows {
				if i&255 == 0 && c.ctx.Err() != nil {
					return nil, c.ctx.Err()
				}
				doc := c.cache.docs[r]
				var count int32
				for j := doc.TermStart; j < doc.TermStart+doc.TermCount; j++ {
					if strings.HasPrefix(c.cache.metadata.termNames[c.cache.docTermIDs[j]], terms[0]) {
						count += c.cache.docTermCounts[j]
					}
				}
				if count > 0 {
					e.rows = append(e.rows, int32(r))
					e.counts = append(e.counts, count)
				}
			}
			return c.weight(e, e.rows), nil
		}
		terms = c.cache.prefixTerms(terms[0])
	}
	switch {
	case len(terms) == 0:
		return nil, nil
	case len(terms) == 1 && len(e.words) == 1:
		e.rows, e.counts = c.postings(terms[0])
	case len(terms) > 1:
		if err := c.sumPrefix(e, terms); err != nil {
			return nil, err
		}
	default:
		if err := c.bindPhrase(e); err != nil {
			return nil, err
		}
	}
	rows := e.rows
	if c.filter != nil && len(e.words) == 1 {
		rows = ragIntersectFTSCandidates(ftsCandidates{rows: rows}, c.filter.rows)
	}
	return c.weight(e, rows), nil
}

func (c *fts5Corpus) weight(e *fts5Expr, rows []int32) []int32 {
	e.idf = math.Log((float64(c.n-len(rows)) + 0.5) / (float64(len(rows)) + 0.5))
	if e.idf <= 0 {
		e.idf = 1e-6
	}
	return rows
}

func (c *fts5Corpus) postings(term string) (rows, counts []int32) {
	rows = c.cache.postings[term]
	counts = c.cache.postingDetail(term).Counts
	if len(rows) != len(counts) {
		// An older persisted index may only have document-level counts.
		counts = make([]int32, len(rows))
		id := c.cache.termIDs[term]
		for i, r := range rows {
			counts[i] = int32(c.cache.termFrequency(c.cache.docs[r], id))
		}
	}
	return rows, counts
}

// A prefix is one phrase. Sum occurrences before computing its IDF.
// Broad prefixes use a dense counter to avoid hashing and sorting every hit.
func (c *fts5Corpus) sumPrefix(e *fts5Expr, terms []string) error {
	total := 0
	for _, term := range terms {
		total += len(c.cache.postings[term])
	}
	n := len(c.cache.docs)
	counts := newFTSTermCounter(total >= n/16, n)
	for _, term := range terms {
		if err := c.ctx.Err(); err != nil {
			return err
		}
		rows, freq := c.postings(term)
		if counts.sparse == nil {
			for i, r := range rows {
				counts.dense[r] += freq[i]
			}
		} else {
			for i, r := range rows {
				counts.sparse[r] += freq[i]
			}
		}
	}
	if counts.sparse != nil {
		e.rows = make([]int32, 0, len(counts.sparse))
		for r := range counts.sparse {
			e.rows = append(e.rows, r)
		}
		slices.Sort(e.rows)
		e.counts = make([]int32, len(e.rows))
		for i, r := range e.rows {
			e.counts[i] = counts.sparse[r]
		}
	} else {
		e.rows = make([]int32, 0, min(n, total))
		e.counts = counts.dense[:0]
		for r, count := range counts.dense {
			if count > 0 {
				e.rows = append(e.rows, int32(r))
				e.counts = append(e.counts, count)
			}
		}
	}
	return nil
}

// Every exact word must be present. Start at the shortest posting list,
// especially for phrases beginning with a common word. A trailing prefix
// can match multiple terms and cannot serve as this anchor.
func (c *fts5Corpus) bindPhrase(e *fts5Expr) error {
	words := e.words
	var prefix string
	if e.prefix {
		prefix = words[len(words)-1]
		words = words[:len(words)-1]
	}
	ids := make([]int32, len(words))
	var rows []int32
	for i, word := range words {
		postings := c.cache.postings[word]
		if len(postings) == 0 {
			return nil
		}
		if i == 0 || len(postings) < len(rows) {
			rows = postings
		}
		ids[i] = c.cache.termIDs[word]
	}
	if c.filter != nil {
		rows = ragIntersectFTSCandidates(ftsCandidates{rows: rows}, c.filter.rows)
	}
	for i, r := range rows {
		if i&255 == 0 && c.ctx.Err() != nil {
			return c.ctx.Err()
		}
		tokens := c.cache.docTokens(c.cache.docs[r])
		n := fts5PhraseFrequency(tokens, ids, prefix, c.cache.metadata.termNames)
		if n > 0 && len(c.cols) > 1 {
			// Stored positions span columns. Verify positive matches against
			// each field to exclude occurrences that straddle a boundary.
			n = e.phraseCount(c.cache.table.Rows[r], c.cols)
		}
		if n > 0 {
			if e.rows == nil {
				// Bound speculative space for common words that rarely form a phrase.
				capacity := min(len(rows)-i, 1024)
				e.rows = make([]int32, 0, capacity)
				e.counts = make([]int32, 0, capacity)
			}
			e.rows = append(e.rows, r)
			e.counts = append(e.counts, n)
		}
	}
	return nil
}

// Count overlapping occurrences, including the final token for a prefix.
func fts5PhraseFrequency(tokens, ids []int32, prefix string, names []string) int32 {
	last := len(tokens) - len(ids)
	if prefix != "" {
		last--
	}
	var count int32
	if len(ids) == 2 && prefix == "" {
		for i := 1; i < len(tokens); i++ {
			if tokens[i-1] == ids[0] && tokens[i] == ids[1] {
				count++
			}
		}
		return count
	}
	for i := 0; i <= last; i++ {
		if tokens[i] != ids[0] || !slices.Equal(tokens[i+1:i+len(ids)], ids[1:]) {
			continue
		}
		if prefix != "" {
			id := tokens[i+len(ids)]
			if id < 0 || int(id) >= len(names) || !strings.HasPrefix(names[id], prefix) {
				continue
			}
		}
		count++
	}
	return count
}

func (e *fts5Expr) phraseCount(row []any, cols []int) int32 {
	var n int32
	var words []string
	last := len(e.words) - 1
	for _, col := range cols {
		if col >= len(row) || row[col] == nil {
			continue
		}
		words = words[:0]
		ftsUnicodeTokens(valueText(row[col]), func(s string) { words = append(words, s) })
		for i := 0; i+last < len(words); i++ {
			if slices.Equal(words[i:i+last], e.words[:last]) && (words[i+last] == e.words[last] || e.prefix && strings.HasPrefix(words[i+last], e.words[last])) {
				n++
			}
		}
	}
	return n
}

// The heap receives ascending row ids. Advance private slice headers while
// leaving the shared posting arrays immutable.
func (e *fts5Expr) score(row int32, norm float64) float64 {
	if e.op != "" {
		l := e.left.score(row, norm)
		r := e.right.score(row, norm)
		if e.op == "AND" && (l == 0 || r == 0) {
			return 0
		}
		return l + r
	}
	if len(e.rows) > 0 && e.rows[0] < row {
		i, _ := slices.BinarySearch(e.rows, row)
		e.rows, e.counts = e.rows[i:], e.counts[i:]
	}
	if len(e.rows) == 0 || e.rows[0] != row {
		return 0
	}
	score := e.termScore(0, norm)
	e.rows, e.counts = e.rows[1:], e.counts[1:]
	return score
}

func (e *fts5Expr) termScore(i int, norm float64) float64 {
	tf := float64(e.counts[i])
	return e.idf * ((tf * (bm25K1 + 1)) / (tf + norm))
}
