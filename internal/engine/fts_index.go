package engine

// Inverted-index support for FTS_SEARCH.
//
// FTS_SEARCH used to score every document in the corpus on every query: a term
// present in 3 of 20000 chunks cost exactly as much as a term present in all of
// them. For a RAG corpus that is the dominant cost of the whole retrieval path,
// because HYBRID_SEARCH runs a BM25 pass on every question (measured: the
// lexical branch was ~98% of hybrid retrieval time).
//
// Two structures fix that, both built inside the existing tokenized-document
// cache and invalidated by table.Version exactly like it:
//
//   - postings: term -> ascending row indices containing that term. A query's
//     candidate set is derived from these, so documents that cannot match are
//     never scored.
//   - the postings map's key set doubles as the term dictionary. A wildcard is
//     resolved against it ONCE per query (thousands of unique terms) instead of
//     against every token of every document (millions of token instances).
//
// Why restricting candidates cannot change results: ftsScoredLess defines a
// total order on (score desc, rowIdx asc) and ftsPushTopK admits candidates
// only by comparing against the heap root under that same order. The resulting
// top-k is therefore a function of the candidate *set*, not of the order
// candidates are offered in. So long as the candidate set is a superset of the
// true match set and every candidate is still verified with ftsMatchNode and
// scored with ftsScoreNode, the output is identical to a full scan.

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/resources"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const (
	// Thresholds for parallelizing the BM25 scan, mirroring
	// vecSearchParallelMinRows/vecSearchParallelChunkRows in vector_search.go:
	// below these sizes the goroutine and merge overhead outweighs the scan.
	ftsScanParallelMinDocs   = 4096
	ftsScanParallelChunkDocs = 2048
)

// ftsScanWorkerCount picks a worker count for scanning docs documents.
func ftsScanWorkerCount(docs int) int {
	if docs < ftsScanParallelMinDocs {
		return 1
	}
	workers := resources.Workers()
	if workers < 2 {
		return 1
	}
	if maxByDocs := (docs + ftsScanParallelChunkDocs - 1) / ftsScanParallelChunkDocs; workers > maxByDocs {
		workers = maxByDocs
	}
	if workers < 2 {
		return 1
	}
	return workers
}

// ftsScanTopK matches and scores the documents a query could hit and returns the
// k best, scanning in parallel across workers when there are enough documents to
// justify it. The vector branch has scanned in parallel for some time
// (vecSearchTopK); the BM25 branch was single-threaded, which made it the
// long pole of hybrid retrieval on a many-core machine whenever the query's
// terms were too common for the postings index to narrow.
//
// Partitioning cannot affect the result. ftsScoredLess is a total order on
// (score desc, rowIdx asc) and every heap operation here — per-worker pushes and
// the final merge — uses it, so the k best documents and their order depend only
// on which documents were scanned, never on how they were divided up or in which
// order workers finished.
func ftsScanTopK(ctx context.Context, cache ftsDocCacheEntry, node *ftsQueryNode, idf ftsIDFFunc, rows []int32, restricted bool, k int) ([]ftsScored, error) {
	// OR scores are maxima, so the union of each term's top-k contains the
	// exact global top-k. Restricted scans retain the authorization-aware path.
	if !restricted && ftsCanRankPostings(node, k) {
		return ftsDisjunctionTopK(ctx, cache, node, k, nil)
	}
	total := len(cache.docs)
	if restricted {
		total = len(rows)
	}

	workers := ftsScanWorkerCount(total)
	if workers == 1 {
		h, err := ftsScanRange(ctx, cache, node, idf, rows, restricted, 0, total, k)
		if err != nil {
			return nil, err
		}
		return ftsTopKFromHeap(&h, k), nil
	}

	type workerResult struct {
		heapRows ftsScoredHeap
		err      error
	}
	results := make([]workerResult, workers)
	var wg sync.WaitGroup
	chunk := (total + workers - 1) / workers

	for worker := 0; worker < workers; worker++ {
		start := worker * chunk
		end := start + chunk
		if end > total {
			end = total
		}
		if start >= end {
			continue
		}
		wg.Add(1)
		run := func() {
			defer wg.Done()
			// Contain a panic as an ordinary worker error rather than letting it
			// crash the process, matching vecSearchTopK's behavior.
			defer func() {
				if r := recover(); r != nil {
					results[worker].err = fmt.Errorf("FTS_SEARCH: worker panic: %v", r)
				}
			}()
			h, err := ftsScanRange(ctx, cache, node, idf, rows, restricted, start, end, k)
			results[worker] = workerResult{heapRows: h, err: err}
		}
		// Use the caller as one worker instead of parking it for the whole scan.
		if worker == workers-1 {
			run()
		} else {
			go run()
		}
	}
	wg.Wait()

	mergedRows := make(ftsScoredHeap, 0, min(k, total))
	merged := &mergedRows
	for i := range results {
		if results[i].err != nil {
			return nil, results[i].err
		}
		// Merge the local winners directly; only the final heap needs sorting.
		for _, sr := range results[i].heapRows {
			ftsPushTopK(merged, sr.rowIdx, sr.score, k)
		}
	}
	return ftsTopKFromHeap(merged, k), nil
}

// ftsEvalNode decides whether a document matches and what it scores in a single
// walk of the query tree.
//
// ftsMatchNode and ftsScoreNode walk the same tree and perform the same
// freq[term] lookups, so every matching document used to hash and compare each
// query term twice. Those lookups were 68% of a RAG SELECT's runtime, and half
// of them were redundant.
//
// The results are identical to calling the two functions in sequence, which
// TestFTSCandidateRestrictionMatchesFullScan verifies: its oracle still uses the
// separate functions, so any divergence here fails that test. The two remain the
// implementation for the single-text scalar functions (FTS_MATCH/FTS_RANK),
// which have no corpus and cannot use the bound-IDF form.
//
// Short-circuiting is preserved where it is observable. AND returns as soon as
// its left side fails to match, because a non-matching document's score is
// discarded by the caller. OR must still evaluate both sides even once the left
// matches, since its score is the maximum of the two — exactly what
// ftsScoreNode already did.
func ftsEvalNode(cache ftsDocCacheEntry, doc ftsCachedDoc, node *ftsQueryNode, normDocLen float64) (bool, float64) {
	// The normalization is document-local, not query-node-local. Pass the
	// immutable cache by pointer through recursion instead of copying its
	// slices and maps for every node of every matching document.
	lengthNorm := ftsLengthNorm(normDocLen)
	return ftsEvalNodeNormalized(&cache, doc, node, lengthNorm)
}

func ftsEvalNodeNormalized(cache *ftsDocCacheEntry, doc ftsCachedDoc, node *ftsQueryNode, lengthNorm float64) (bool, float64) {
	if node == nil {
		return false, 0
	}
	// Mirrors ftsScoreNode's arithmetic exactly, including the order of
	// operations: float multiplication is not associative, so scaling by IDF
	// after the division is load-bearing for bit-identical scores.
	score := func(weight float64, f int) float64 {
		tf := float64(f)
		if tf == 0 {
			return 0
		}
		s := (tf * (bm25K1 + 1)) / (tf + lengthNorm)
		return s * weight
	}

	switch node.op {
	case "TERM":
		f := cache.termFrequency(doc, node.termID)
		return f > 0, score(node.termIDF, f)

	case ftsExpandedOp:
		matched := false
		var sum float64
		for i, id := range node.termIDNs {
			f := cache.termFrequency(doc, id)
			if f == 0 {
				continue
			}
			matched = true
			sum += score(node.termIDFs[i], f)
		}
		return matched, sum

	case "PHRASE":
		if len(node.phrase) == 0 {
			// ftsMatchNode treats an empty phrase as matching; ftsScoreNode
			// scores it 0. Both are preserved.
			return true, 0
		}
		if !ftsPhraseMatchIDs(node.termIDNs, cache.docTokens(doc)) {
			return false, 0
		}
		var sum float64
		for i, id := range node.termIDNs {
			sum += score(node.termIDFs[i], cache.termFrequency(doc, id))
		}
		return true, sum * phraseMatchBonus

	case "AND":
		leftMatched, leftScore := ftsEvalNodeNormalized(cache, doc, node.left, lengthNorm)
		if !leftMatched {
			return false, 0
		}
		rightMatched, rightScore := ftsEvalNodeNormalized(cache, doc, node.right, lengthNorm)
		if !rightMatched {
			return false, 0
		}
		return true, leftScore + rightScore

	case "OR":
		if len(node.termIDNs) > 0 {
			// Literal disjunctions are the default hybrid text query. Evaluate
			// their bound leaves directly, retaining OR's maximum-score rule.
			matched, best := false, 0.0
			for i, id := range node.termIDNs {
				f := cache.termFrequency(doc, id)
				if f > 0 {
					matched = true
					if value := score(node.termIDFs[i], f); value > best {
						best = value
					}
				}
			}
			return matched, best
		}
		leftMatched, leftScore := ftsEvalNodeNormalized(cache, doc, node.left, lengthNorm)
		rightMatched, rightScore := ftsEvalNodeNormalized(cache, doc, node.right, lengthNorm)
		if leftScore > rightScore {
			return leftMatched || rightMatched, leftScore
		}
		return leftMatched || rightMatched, rightScore

	case "NOT":
		matched, _ := ftsEvalNodeNormalized(cache, doc, node.operand, lengthNorm)
		return !matched, 0

	default:
		// PREFIX/WILDCARD reach here only if the tree was never expanded, which
		// cannot happen on the corpus path (ftsExpandQuery runs first and
		// ftsBindIDF resolves the result). Treat as no match rather than
		// silently scoring, so a future caller that skips expansion fails
		// visibly in tests instead of returning wrong scores.
		return false, 0
	}
}

// ftsPhraseMatchIDs reports whether tokens contains phrase as a consecutive
// subsequence, comparing term ids. Same algorithm as ftsPhraseMatch, on int32s
// instead of strings.
func ftsPhraseMatchIDs(phrase []int32, tokens []int32) bool {
	if len(phrase) == 0 || len(phrase) > len(tokens) {
		return len(phrase) == 0
	}
	for _, id := range phrase {
		if id < 0 {
			return false // a term absent from the corpus cannot appear
		}
	}
	for i := 0; i <= len(tokens)-len(phrase); i++ {
		match := true
		for j, p := range phrase {
			if tokens[i+j] != p {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// ftsScanRange scores the half-open slice [start, end) of either the candidate
// row list (restricted) or the whole corpus, returning a size-k heap.
func ftsScanRange(ctx context.Context, cache ftsDocCacheEntry, node *ftsQueryNode, idf ftsIDFFunc, rows []int32, restricted bool, start, end, k int) (ftsScoredHeap, error) {
	heapRows := make(ftsScoredHeap, 0, min(k, end-start))
	for i := start; i < end; i++ {
		if i&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		ri := i
		if restricted {
			ri = int(rows[i])
			if ri < 0 || ri >= len(cache.docs) {
				continue
			}
		}
		doc := cache.docs[ri]
		if !doc.Valid {
			continue
		}
		normDocLen := doc.DocLen
		if cache.avgDocLen > 0 {
			normDocLen = doc.DocLen / cache.avgDocLen
		}
		if node == nil {
			// A nil query tree previously bypassed the match check and scored
			// every valid document 0. FTS_SEARCH rejects an empty query before
			// reaching here, but preserve the behavior for direct callers.
			ftsPushTopK(&heapRows, ri, 0, k)
			continue
		}
		matched, score := ftsEvalNode(cache, doc, node, normDocLen)
		if !matched {
			continue
		}
		ftsPushTopK(&heapRows, ri, score, k)
	}
	return heapRows, nil
}

// ftsCandidates is the set of rows a query could possibly match.
//
// unrestricted means "no sound restriction was derivable, scan everything" —
// the safe fallback, and the only correct answer for a query whose match set is
// defined by negation (see ftsQueryCandidates).
type ftsCandidates struct {
	rows         []int32
	unrestricted bool
}

func ftsUnrestricted() ftsCandidates { return ftsCandidates{unrestricted: true} }

// ftsExpandedOp is a query node produced only for the corpus-backed search
// path: a PREFIX or WILDCARD atom with its matching dictionary terms already
// resolved and sorted.
//
// It exists for two reasons. Speed: the original nodes test their pattern
// against every token of every candidate document, whereas the dictionary is
// swept once per query. Determinism: PREFIX/WILDCARD scoring sums a float64 per
// matching token while iterating a Go map, and map iteration order is
// randomized, so identical queries against an unchanged corpus returned
// slightly different scores from run to run. Summing over a sorted term list
// makes the score reproducible.
const ftsExpandedOp = "EXPANDED"

// ftsExpandQuery rewrites PREFIX and WILDCARD nodes into ftsExpandedOp nodes
// whose terms are the dictionary terms they match, sorted.
//
// The rewrite is score-preserving by construction. Every token of every
// document is a dictionary key, so {tokens of doc matching pattern} equals
// {dictionary terms matching pattern} ∩ {tokens of doc}; scoring the latter
// sums exactly the same (term, frequency) pairs. Terms absent from a document
// contribute termScore(t, 0) == 0 and are skipped.
//
// The returned tree shares unmodified subtrees with the input. Nodes are only
// ever replaced, never mutated in place, because a parsed query tree may be
// reused (nothing here may disturb the caller's node).
func ftsExpandQuery(node *ftsQueryNode, postings map[string][]int32) *ftsQueryNode {
	if node == nil {
		return nil
	}
	switch node.op {
	case "PREFIX":
		return &ftsQueryNode{op: ftsExpandedOp, phrase: ftsTermsWithPrefix(postings, node.prefix)}
	case "WILDCARD":
		return &ftsQueryNode{op: ftsExpandedOp, phrase: ftsTermsMatchingPattern(postings, node.pattern)}
	case "AND", "OR":
		left := ftsExpandQuery(node.left, postings)
		right := ftsExpandQuery(node.right, postings)
		if left == node.left && right == node.right {
			return node
		}
		return &ftsQueryNode{op: node.op, left: left, right: right}
	case "NOT":
		operand := ftsExpandQuery(node.operand, postings)
		if operand == node.operand {
			return node
		}
		return &ftsQueryNode{op: "NOT", operand: operand}
	default:
		// TERM and PHRASE need no expansion.
		return node
	}
}

// ftsBindIDF returns a copy of node with every term's inverse document
// frequency precomputed, so scoring a document costs a multiply instead of a
// closure call, a postings lookup and a math.Log per term.
//
// IDF is a function of the term and the corpus alone, so it is invariant across
// the documents a single query scores — yet ftsScoreNode used to evaluate it
// once per (term, document) pair. On a 20,000-document corpus a four-term query
// paid 80,000 logarithms to compute four distinct values.
//
// Nodes are copied rather than annotated in place: a caller's parsed tree may be
// reused across queries and corpora, and IDF is only valid for the corpus it was
// derived from. PREFIX and WILDCARD nodes are left unbound — on this path
// ftsExpandQuery has already replaced them, and where it has not (the
// single-text scalar functions) there is no corpus to bind against.
func ftsBindIDF(node *ftsQueryNode, idf ftsIDFFunc, termIDs map[string]int32) *ftsQueryNode {
	if node == nil || idf == nil {
		return node
	}
	// A term the corpus has never seen gets id -1, which no document run
	// contains, so it simply never matches — the same outcome as a zero
	// frequency from the string map.
	lookup := func(term string) int32 {
		if id, ok := termIDs[term]; ok {
			return id
		}
		return -1
	}
	switch node.op {
	case "TERM":
		return &ftsQueryNode{op: "TERM", term: node.term,
			idfBound: true, termIDF: idf(node.term), termID: lookup(node.term)}
	case "PHRASE", ftsExpandedOp:
		weights := make([]float64, len(node.phrase))
		ids := make([]int32, len(node.phrase))
		for i, term := range node.phrase {
			weights[i] = idf(term)
			ids[i] = lookup(term)
		}
		return &ftsQueryNode{op: node.op, phrase: node.phrase,
			idfBound: true, termIDFs: weights, termIDNs: ids}
	case "AND", "OR":
		if node.op == "OR" {
			// Both scoring paths consume a flat list. Binding every subtree
			// would retain all prefixes of a long OR chain. A new filter can
			// reuse the term names but must bind its own IDs and weights.
			terms := node.orTermsBound
			if node.orTermsComputed {
				terms = node.orTerms
			} else if terms == nil {
				terms, _ = ftsLiteralORTerms(node)
			}
			if len(terms) > 0 {
				bound := &ftsQueryNode{op: "OR", orTermsBound: terms,
					termIDNs: make([]int32, len(terms)), termIDFs: make([]float64, len(terms))}
				for i, term := range terms {
					bound.termIDNs[i], bound.termIDFs[i] = lookup(term), idf(term)
				}
				return bound
			}
		}
		return &ftsQueryNode{op: node.op,
			left:  ftsBindIDF(node.left, idf, termIDs),
			right: ftsBindIDF(node.right, idf, termIDs)}
	case "NOT":
		return &ftsQueryNode{op: "NOT", operand: ftsBindIDF(node.operand, idf, termIDs)}
	default:
		return node
	}
}

// ftsTermsWithPrefix returns the sorted dictionary terms starting with prefix.
func ftsTermsWithPrefix(postings map[string][]int32, prefix string) []string {
	var out []string
	for term := range postings {
		if strings.HasPrefix(term, prefix) {
			out = append(out, term)
		}
	}
	sort.Strings(out)
	return out
}

// ftsTermsMatchingPattern returns the sorted dictionary terms matching pattern.
func ftsTermsMatchingPattern(postings map[string][]int32, pattern []ftsWildcardAtom) []string {
	var out []string
	for term := range postings {
		if ftsWildcardMatch(pattern, term) {
			out = append(out, term)
		}
	}
	sort.Strings(out)
	return out
}

// ftsQueryCandidates derives a superset of the rows node can match.
//
// The rule per node type:
//
//	TERM      postings for the term
//	EXPANDED  union of postings over the resolved terms
//	PHRASE    intersection over the phrase's terms — a phrase requires all of
//	          them to be present (an empty phrase matches everything)
//	AND       intersection of both sides, treating unrestricted as identity
//	OR        union of both sides; unrestricted if either side is
//	NOT        *unrestricted* — a document containing none of the query's terms
//	          can satisfy a negation, so no postings list can bound it
//	PREFIX/WILDCARD
//	          unrestricted; these only survive un-expanded on paths with no
//	          dictionary, and guessing would be unsound
//
// NOT propagating unrestricted through OR is what keeps `a OR NOT b` correct
// (full scan), while AND's identity treatment still restricts the common and
// useful `a AND NOT b` to a's postings.
//
// maxUseful is the size past which a candidate list stops being worth building:
// a set covering most of the corpus saves no scoring work, and materializing it
// costs allocation and copying that a plain scan does not. Exceeding it yields
// unrestricted, which is always a sound answer. Bailing out early matters — a
// query of several common terms would otherwise union its way to a
// corpus-sized list only for the caller to discard it and scan anyway.
func ftsQueryCandidates(node *ftsQueryNode, postings map[string][]int32, numRows int) ftsCandidates {
	return ftsQueryCandidatesLimit(node, postings, numRows, numRows/2)
}

func ftsQueryCandidatesLimit(node *ftsQueryNode, postings map[string][]int32, numRows, maxUseful int) ftsCandidates {
	if node == nil {
		return ftsCandidates{}
	}
	switch node.op {
	case "TERM":
		p := postings[node.term]
		if len(p) > maxUseful {
			return ftsUnrestricted()
		}
		return ftsCandidates{rows: p}

	case ftsExpandedOp:
		if len(node.phrase) == 0 {
			// No dictionary term matches the pattern, so nothing can match.
			return ftsCandidates{}
		}
		lists := make([][]int32, 0, len(node.phrase))
		total := 0
		for _, term := range node.phrase {
			if p := postings[term]; len(p) > 0 {
				lists = append(lists, p)
				total += len(p)
				// Overlap could still leave the union small, so this is
				// pessimistic; it trades a rare missed restriction for never
				// building a union larger than a scan.
				if total > maxUseful {
					return ftsUnrestricted()
				}
			}
		}
		return ftsCandidates{rows: ftsUnionAll(lists, numRows)}

	case "PHRASE":
		if len(node.phrase) == 0 {
			return ftsUnrestricted()
		}
		// The intersection cannot exceed the shortest postings list, so that
		// length decides up front whether a restriction is worth materializing.
		// Checking first avoids allocating a corpus-sized intermediate for a
		// phrase made of common terms.
		shortest := -1
		for _, term := range node.phrase {
			n := len(postings[term])
			if n == 0 {
				return ftsCandidates{} // a missing phrase term means no match
			}
			if shortest < 0 || n < shortest {
				shortest = n
			}
		}
		if shortest > maxUseful {
			return ftsUnrestricted()
		}
		var acc []int32
		for i, term := range node.phrase {
			p := postings[term]
			if i == 0 {
				acc = p
				continue
			}
			acc = ftsIntersect(acc, p)
			if len(acc) == 0 {
				return ftsCandidates{}
			}
		}
		return ftsCandidates{rows: acc}

	case "AND":
		// An intersection only shrinks, so each side is resolved against the
		// full corpus bound rather than maxUseful: a side that is individually
		// too broad to be worth materializing can still be intersected away by
		// a selective sibling.
		left := ftsQueryCandidatesLimit(node.left, postings, numRows, numRows)
		right := ftsQueryCandidatesLimit(node.right, postings, numRows, numRows)
		switch {
		case left.unrestricted && right.unrestricted:
			return ftsUnrestricted()
		case left.unrestricted:
			return right
		case right.unrestricted:
			return left
		}
		// The intersection cannot exceed the shorter side. If even that is too
		// broad to be worth materializing, skip it: the result would very likely
		// be discarded for a full scan anyway, and building it costs an
		// allocation proportional to the corpus. When one side *is* selective,
		// the allocation is bounded by it, which is the case worth serving.
		if len(left.rows) > maxUseful && len(right.rows) > maxUseful {
			return ftsUnrestricted()
		}
		return ftsCandidates{rows: ftsIntersect(left.rows, right.rows)}

	case "OR":
		left := ftsQueryCandidatesLimit(node.left, postings, numRows, maxUseful)
		if left.unrestricted {
			// A union only grows, so one unrestricted side settles it without
			// resolving the other.
			return ftsUnrestricted()
		}
		right := ftsQueryCandidatesLimit(node.right, postings, numRows, maxUseful)
		if right.unrestricted {
			return ftsUnrestricted()
		}
		if len(left.rows)+len(right.rows) > maxUseful {
			return ftsUnrestricted()
		}
		return ftsCandidates{rows: ftsUnion(left.rows, right.rows)}

	case "NOT":
		return ftsUnrestricted()

	default:
		return ftsUnrestricted()
	}
}

// ftsUnion merges two ascending, duplicate-free row lists.
func ftsUnion(a, b []int32) []int32 {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	out := make([]int32, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		case a[i] > b[j]:
			out = append(out, b[j])
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	return append(out, b[j:]...)
}

// ftsIntersect intersects two ascending, duplicate-free row lists.
func ftsIntersect(a, b []int32) []int32 {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	if len(a)/len(b) >= 16 {
		out, _ := retrievalIntersectSparse(b, a, make([]int32, 0, len(b)))
		return out
	}
	if len(b)/len(a) >= 16 {
		out, _ := retrievalIntersectSparse(a, b, make([]int32, 0, len(a)))
		return out
	}
	// Iterate the shorter list's span; the two-pointer walk is O(len(a)+len(b))
	// either way, but the output cannot exceed the shorter input.
	shorter := len(a)
	if len(b) < shorter {
		shorter = len(b)
	}
	out := make([]int32, 0, shorter)
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

// ftsUnionAll unions many ascending row lists.
//
// Pairwise merging would be O(total × lists) in the worst case; a broad
// wildcard can resolve to a thousand terms. Marking a presence bitmap and then
// scanning it in row order is O(total + numRows) and yields ascending output
// with no sort. For a handful of short lists the bitmap allocation is not worth
// it, so those merge pairwise.
func ftsUnionAll(lists [][]int32, numRows int) []int32 {
	switch len(lists) {
	case 0:
		return nil
	case 1:
		return lists[0]
	}

	total := 0
	for _, l := range lists {
		total += len(l)
	}
	if len(lists) <= 4 && total < numRows/8 {
		out := lists[0]
		for _, l := range lists[1:] {
			out = ftsUnion(out, l)
		}
		return out
	}

	present := make([]bool, numRows)
	distinct := 0
	for _, l := range lists {
		for _, row := range l {
			if row >= 0 && int(row) < numRows && !present[row] {
				present[row] = true
				distinct++
			}
		}
	}
	out := make([]int32, 0, distinct)
	for row := 0; row < numRows; row++ {
		if present[row] {
			out = append(out, int32(row))
		}
	}
	return out
}

// ftsCandidateScanIsCheaper reports whether iterating an explicit candidate
// list beats scanning the corpus.
//
// Candidate iteration touches len(rows) documents; a full scan touches numRows.
// Once a candidate set covers a large share of the corpus, the indirection buys
// nothing and the full scan has better locality, so the caller falls back to it.
// Either path returns identical results, so this is purely a cost choice.
func ftsCandidateScanIsCheaper(rows []int32, numRows int) bool {
	if numRows <= 0 {
		return false
	}
	return len(rows)*2 < numRows
}

// ftsDisjunctionTopK reads postings instead of probing every query term in
// every document. Any omitted document has at least k better documents for
// the term supplying its maximum score, and thus cannot enter the OR top-k.
func ftsDisjunctionTopK(ctx context.Context, cache ftsDocCacheEntry, node *ftsQueryNode, k int, allowed []int32) ([]ftsScored, error) {
	capacity := min(k, len(cache.docs))
	if allowed != nil {
		capacity = min(capacity, len(allowed))
	}
	if node.op == "TERM" {
		h := make(ftsScoredHeap, 0, min(capacity, len(cache.postings[node.term])))
		if err := ftsTermPostingTopK(ctx, &cache, node.term, node.termID, node.termIDF, k, &h, allowed, nil); err != nil {
			return nil, err
		}
		return ftsTopKFromHeap(&h, k), nil
	}
	// node was produced by ftsBindIDF's OR branch (both callers of this
	// function guard on len(node.termIDNs) > 0, which only that branch sets),
	// so its literal-OR term list is already cached on orTermsBound. Reading
	// it directly avoids re-walking the query tree — allocating a fresh
	// slice at every OR level — for a list ftsBindIDF already computed once
	// to build termIDNs/termIDFs above.
	terms := node.orTermsBound
	order := make([]int, len(terms))
	maxMerged, maxPostings, activeTerms := 0, 0, 0
	for i, term := range terms {
		order[i] = i
		count := len(cache.postings[term])
		if count > 0 {
			activeTerms++
		}
		maxMerged += min(capacity-maxMerged, count)
		maxPostings = max(maxPostings, count)
	}
	slices.SortFunc(order, func(i, j int) int { return cmp.Compare(node.termIDFs[j], node.termIDFs[i]) })
	// BM25's frequency factor is bounded by k1+1. Round the bound upward
	// through each floating-point operation; strict comparison preserves ties.
	factor := bm25K1 + 1
	for i := 0; i < 3; i++ {
		factor = math.Nextafter(factor, math.Inf(1))
	}
	// A two-byte slot per document saves scratch when the requested window
	// is wide and at least one posting list can supply a substantial part of it.
	if allowed == nil && activeTerms > 1 && maxMerged == capacity && capacity >= 512 && capacity <= math.MaxUint16 &&
		maxPostings >= capacity/2 && len(cache.docs) <= 24*capacity {
		return ftsIndexedDisjunctionTopK(ctx, &cache, node, order, capacity, factor)
	}

	var merged, scratch []ftsScored
	var seen map[int]struct{}
	var local ftsScoredHeap
	for _, i := range order {
		term := terms[i]
		upper := math.Nextafter(factor*node.termIDFs[i], math.Inf(1))
		if len(merged) == k && upper < merged[len(merged)-1].score {
			break
		}
		if err := checkCtx(ctx); err != nil {
			return nil, err
		}
		if limit := min(capacity, len(cache.postings[term])); cap(local) < limit {
			local = make(ftsScoredHeap, 0, limit)
		}
		if err := ftsTermPostingTopK(ctx, &cache, term, node.termIDNs[i], node.termIDFs[i], k, &local, allowed, nil); err != nil {
			return nil, err
		}
		if len(local) == 0 {
			continue
		}
		hits := ftsTopKFromHeap(&local, k)
		if len(merged) == 0 {
			merged = hits
			continue
		}
		local = hits[:0]
		if len(merged) == k && !ftsScoredLess(hits[0], merged[len(merged)-1]) {
			continue
		}
		if size := min(capacity, len(merged)+len(hits)); cap(scratch) < size {
			scratch = make([]ftsScored, 0, size)
		}
		if seen == nil {
			seen = make(map[int]struct{}, maxMerged)
		}
		scratch, merged = merged[:0], ftsMergeRankedPostingsTopK(scratch, merged, hits, seen, k)
	}
	return merged, nil
}

// For OR, a document's score is its best term score. Once a document falls
// outside the global heap, its old score cannot matter again because the
// cutoff only rises. A better score from a later term can still reenter.
func ftsIndexedDisjunctionTopK(ctx context.Context, cache *ftsDocCacheEntry, node *ftsQueryNode, order []int, k int, factor float64) ([]ftsScored, error) {
	slots := make([]uint16, len(cache.docs))
	heap := make(ftsScoredHeap, 0, k)
	for _, i := range order {
		idf := node.termIDFs[i]
		if len(heap) == k && math.Nextafter(factor*idf, math.Inf(1)) < heap[0].score {
			break
		}
		if err := ftsTermPostingTopK(ctx, cache, node.orTermsBound[i], node.termIDNs[i], idf, k, &heap, nil, slots); err != nil {
			return nil, err
		}
	}
	if len(heap) < k {
		for i := len(heap)/2 - 1; i >= 0; i-- {
			ftsScoredHeapDown(heap, i)
		}
	}
	return ftsTopKFromHeap(&heap, k), nil
}

func ftsPushIndexedTopK(heap *ftsScoredHeap, slots []uint16, row int, score float64, k int) {
	rows := *heap
	full := len(rows) == k
	hit := ftsScored{rowIdx: row, score: score}
	if full && !ftsScoredLess(hit, rows[0]) {
		return
	}
	if slot := int(slots[row]) - 1; slot >= 0 {
		if score > rows[slot].score {
			rows[slot].score = score
			if full {
				ftsIndexedHeapDown(rows, slots, slot)
			}
		}
		return
	}
	if full {
		slots[rows[0].rowIdx] = 0
		rows[0] = hit
		ftsIndexedHeapDown(rows, slots, 0)
		return
	}
	rows = append(rows, hit)
	*heap = rows
	slots[row] = uint16(len(rows))
	if len(rows) == k {
		for i := len(rows)/2 - 1; i >= 0; i-- {
			ftsIndexedHeapDown(rows, slots, i)
		}
	}
}

func ftsIndexedHeapDown(rows ftsScoredHeap, slots []uint16, parent int) {
	root := rows[parent]
	for {
		child := 2*parent + 1
		if child >= len(rows) {
			break
		}
		if child+1 < len(rows) && rows.Less(child+1, child) {
			child++
		}
		if !ftsScoredLess(root, rows[child]) {
			break
		}
		rows[parent] = rows[child]
		slots[rows[parent].rowIdx] = uint16(parent + 1)
		parent = child
	}
	rows[parent] = root
	slots[root.rowIdx] = uint16(parent + 1)
}

// Each run is ranked best-first. When a row appears in both, its first
// occurrence has the maximum score. The merge only tracks rows it emits.
func ftsMergeRankedPostingsTopK(out, a, b []ftsScored, seen map[int]struct{}, k int) []ftsScored {
	clear(seen)
	for len(out) < k && (len(a) != 0 || len(b) != 0) {
		var hit ftsScored
		if len(b) == 0 || len(a) != 0 && !ftsScoredLess(b[0], a[0]) {
			hit, a = a[0], a[1:]
		} else {
			hit, b = b[0], b[1:]
		}
		if _, exists := seen[hit.rowIdx]; !exists {
			seen[hit.rowIdx] = struct{}{}
			out = append(out, hit)
		}
	}
	return out
}

func ftsCanRankPostings(node *ftsQueryNode, k int) bool {
	return k > 0 && node != nil &&
		(node.op == "TERM" && node.idfBound || node.op == "OR" && len(node.termIDNs) > 0)
}

// A sorted, duplicate-free authorization set spanning exactly its length
// contains every row between its endpoints. Keep absolute posting positions
// so frequency counts and pruning blocks remain aligned.
func ftsPostingRange[ID int | int32](postings []int32, allowed []ID) (start, end int, contiguous bool) {
	if len(allowed) == 0 {
		return 0, 0, true
	}
	first, last := int64(allowed[0]), int64(allowed[len(allowed)-1])
	if last-first != int64(len(allowed)-1) {
		return 0, 0, false
	}
	start = sort.Search(len(postings), func(i int) bool { return int64(postings[i]) >= first })
	end = sort.Search(len(postings), func(i int) bool { return int64(postings[i]) > last })
	return start, end, true
}

// ftsSkipBlock bounds BM25 using the highest frequency and shortest
// document. For a single occurrence the numerator is fixed and only the
// denominator can increase. Equal scores then favor the earlier row.
func ftsSkipBlock(block storage.FTSPostingBlock, avg, idf float64, firstRow int, worst ftsScored) bool {
	norm := block.MinDocLen
	if avg > 0 {
		norm /= avg
	}
	tf := float64(block.MaxFrequency)
	bound := ((tf * (bm25K1 + 1)) / (tf + ftsLengthNorm(norm))) * idf
	if block.MaxFrequency == 1 {
		return bound < worst.score || bound == worst.score && firstRow >= worst.rowIdx
	}
	// Round outwards when frequencies can vary within the block.
	for n := 0; n < 8; n++ {
		bound = math.Nextafter(bound, math.Inf(1))
	}
	return bound < worst.score
}

// ftsTermPostingTopK scores one term with the same conservative block bounds
// as OR retrieval. Single-term queries need no union map or second heap.
func ftsTermPostingTopK(ctx context.Context, cache *ftsDocCacheEntry, term string, termID int32, idf float64, k int, local *ftsScoredHeap, allowed []int32, slots []uint16) error {
	postings := cache.postings[term]
	start, end := 0, len(postings)
	if allowed != nil {
		var contiguous bool
		start, end, contiguous = ftsPostingRange(postings, allowed)
		if !contiguous {
			return ftsFilteredTermPostingTopK(ctx, cache, term, termID, idf, k, local, allowed)
		}
	}
	if err := checkCtx(ctx); err != nil {
		return err
	}
	detail := cache.postingDetail(term)
	frequencies, blocks := detail.Counts, detail.Blocks
	for pi := start; pi < end; pi++ {
		if pi%storage.FTSPostingBlockSize == 0 && len(*local) == k && pi/storage.FTSPostingBlockSize < len(blocks) {
			block := blocks[pi/storage.FTSPostingBlockSize]
			if ftsSkipBlock(block, cache.avgDocLen, idf, int(postings[pi]), (*local)[0]) {
				if err := checkCtx(ctx); err != nil {
					return err
				}
				pi += storage.FTSPostingBlockSize - 1
				continue
			}
		}
		row := postings[pi]
		if pi&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return err
			}
		}
		ri := int(row)
		doc := cache.docs[ri]
		if !doc.Valid {
			continue
		}
		norm := doc.DocLen
		if cache.avgDocLen > 0 {
			norm /= cache.avgDocLen
		}
		// Frequencies are position-aligned with postings. The fallback supports
		// manually constructed runtime entries without the persisted field.
		frequency := 0
		if len(frequencies) == len(postings) {
			frequency = int(frequencies[pi])
		} else {
			frequency = cache.termFrequency(doc, termID)
		}
		if frequency <= 0 {
			continue
		}
		tf := float64(frequency)
		lengthNorm := ftsLengthNorm(norm)
		score := ((tf * (bm25K1 + 1)) / (tf + lengthNorm)) * idf
		if slots == nil {
			ftsPushTopK(local, ri, score, k)
		} else {
			ftsPushIndexedTopK(local, slots, ri, score, k)
		}
	}
	return nil
}

// Keep the restricted loop separate so ordinary unfiltered scoring pays no
// per-posting authorization branch. Both loops use the same BM25 arithmetic.
func ftsFilteredTermPostingTopK(ctx context.Context, cache *ftsDocCacheEntry, term string, termID int32, idf float64, k int, local *ftsScoredHeap, allowed []int32) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	detail := cache.postingDetail(term)
	frequencies, blocks := detail.Counts, detail.Blocks
	postings := cache.postings[term]
	// A rare term in an OR query can span the whole authorization set.
	// Seek only on that side so pi stays aligned with posting metadata.
	sparse := len(postings) <= len(allowed)/16
	allowedPos := 0
	nextContextCheck := 1024
	for pi := 0; pi < len(postings); pi++ {
		if pi >= nextContextCheck {
			if err := checkCtx(ctx); err != nil {
				return err
			}
			nextContextCheck = pi + 1024
		}
		row := postings[pi]
		for allowedPos < len(allowed) && allowed[allowedPos] < row {
			allowedPos++
			if sparse {
				allowedPos += retrievalLowerBound(allowed[allowedPos:], int64(row))
				break
			}
		}
		if allowedPos == len(allowed) {
			break
		}
		target := allowed[allowedPos]
		if row < target {
			const lookahead = 8
			if pi+lookahead < len(postings) && postings[pi+lookahead] < target {
				// Sorted, distinct IDs advance by at least one per posting.
				// The row-ID difference bounds the seek and gives the exact
				// position whenever the intervening postings are consecutive.
				end := int(min(int64(len(postings)-1), int64(pi)+int64(target)-int64(row)))
				switch last := postings[end]; {
				case last < target:
					return nil
				case last == target:
					pi = end - 1
				default:
					start := pi + lookahead + 1
					pi = start + sort.Search(end-start, func(i int) bool { return postings[start+i] >= target }) - 1
				}
			}
			continue
		}
		allowedPos++
		if pi%storage.FTSPostingBlockSize == 0 && len(*local) == k && pi/storage.FTSPostingBlockSize < len(blocks) {
			block := blocks[pi/storage.FTSPostingBlockSize]
			if ftsSkipBlock(block, cache.avgDocLen, idf, int(postings[pi]), (*local)[0]) {
				if err := checkCtx(ctx); err != nil {
					return err
				}
				pi += storage.FTSPostingBlockSize - 1
				continue
			}
		}
		ri := int(row)
		doc := cache.docs[ri]
		if !doc.Valid {
			continue
		}
		norm := doc.DocLen
		if cache.avgDocLen > 0 {
			norm /= cache.avgDocLen
		}
		// Frequencies are position-aligned with postings. The fallback supports
		// manually constructed runtime entries without the persisted field.
		frequency := 0
		if len(frequencies) == len(postings) {
			frequency = int(frequencies[pi])
		} else {
			frequency = cache.termFrequency(doc, termID)
		}
		if frequency <= 0 {
			continue
		}
		tf := float64(frequency)
		lengthNorm := ftsLengthNorm(norm)
		score := ((tf * (bm25K1 + 1)) / (tf + lengthNorm)) * idf
		ftsPushTopK(local, ri, score, k)
	}
	return nil
}

// Keep a common rounding boundary for document and posting-oriented scoring.
//
//go:noinline
func ftsLengthNorm(normalizedLength float64) float64 {
	return bm25K1 * (1 - bm25B + bm25B*normalizedLength)
}
