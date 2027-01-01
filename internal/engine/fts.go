// Package engine provides a lightweight Full-Text Search (FTS) engine inspired
// by SQLite FTS5.
//
// Design:
//   - CREATE VIRTUAL TABLE t USING fts(col1, col2) creates a regular tinySQL
//     table with FTS indexing enabled.
//   - FTS_SEARCH builds a tokenized-document cache and an inverted index (term
//     postings) lazily per searched column set, invalidated by table.Version —
//     append and update deltas are applied lazily; structural changes rebuild.
//   - FTS_MATCH(text, query) – boolean match check with phrase/boolean query support
//   - FTS_RANK(text, query)  – BM25-like relevance score
//   - FTS_SNIPPET(text, query [, before, after, ellipsis, max_tokens]) – highlighted snippet
//   - FTS_HIGHLIGHT(text, query [, before, after]) – full-text highlighting alias
//   - BM25(text, query)      – alias for FTS_RANK
//   - FTS_SEARCH table-valued function for corpus-level k-nearest search
//   - CONTAINS_ALL(text, term1, term2, ...)   – true iff every term is a substring of text
//   - CONTAINS_ANY(text, term1, term2, ...)   – true iff any term is a substring of text
//   - CONTAINS_SCORE(text, term1, term2, ...) – count of the given terms found in text
//
// Query syntax supported by FTS_MATCH / FTS_RANK:
//
//	word         – single term
//	"phrase"     – exact phrase (consecutive tokens)
//	word*        – wildcard term (* / % = any sequence, ? / _ = one character)
//	A AND B      – both terms must match
//	A OR B       – either term must match
//	NOT A        – term must not match
//	A B          – implicit AND (same as A AND B)
//
// FTS_MATCH / FTS_RANK vs. CONTAINS_ALL / CONTAINS_ANY / CONTAINS_SCORE:
// FTS_MATCH and FTS_RANK tokenize, stem, and strip stop words from both the
// text and the query, and support a rich boolean query language (phrases,
// prefix wildcards, NOT, nested AND/OR) — they're the right choice for
// natural-language search boxes. CONTAINS_ALL, CONTAINS_ANY, and
// CONTAINS_SCORE instead do a raw case-insensitive substring match against a
// fixed list of literal terms, with no tokenizing, stemming, or query syntax
// — they're the right choice for exact codes/IDs/numbers (which stemming
// would mangle), or for a simple "must contain all/any of these words"
// filter without learning FTS_MATCH's query grammar.
package engine

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ─────────────────────────── Stop words ──────────────────────────────────────

// Match the fixed tokenizer vocabulary without hashing each token.
func ftsIsStopWord(token string) bool {
	switch token {
	case "a", "an", "the", "and", "or", "but", "in", "on", "at", "to",
		"for", "of", "with", "by", "is", "was", "are", "be", "it", "as":
		return true
	default:
		return false
	}
}

// ─────────────────────────── Tokenizer ───────────────────────────────────────

// ftsTokenize splits text into lowercase tokens, removing stop words.
//
// The scan itself is delegated to ftsForEachToken, whose byte-wise delimiter
// rule is equivalent to the rune-wise one this used to implement inline (both
// treat every byte/rune outside [a-zA-Z0-9] as a delimiter, and every byte of a
// multi-byte rune is >= 0x80 and therefore a delimiter either way) — see that
// function's doc comment, which already records the equivalence.
//
// What that buys: the previous implementation unconditionally built a
// punctuation-stripped, case-folded copy of the entire text through a
// strings.Builder before it could call strings.Fields, so every row of a scalar
// FTS_MATCH/FTS_RANK paid one full-length allocation plus a rune-decoding pass
// over its text. ftsForEachToken yields tokens as substrings of its input and
// allocates nothing, except that it folds case per token — so text containing
// uppercase is lowercased once, up front, in a single byte-wise pass. Text that
// is already lowercase (the normal case for a normalized corpus) now allocates
// only the returned token slice.
func ftsTokenize(text string) []string {
	scan := text
	if ftsHasASCIIUpper(text) {
		scan = ftsToASCIILower(text)
	}
	// Estimated from an average token-plus-delimiter width; append still grows
	// the slice if a text runs shorter-worded than that. Six bytes per token is
	// deliberately close to real English prose (a ~5-letter word plus its
	// delimiter, before stop words are dropped) rather than generous: this slice
	// is 16 bytes per element, so a loose estimate costs more memory than the
	// whole-text copy this function no longer makes.
	out := make([]string, 0, len(text)/6+8)
	ftsForEachToken(scan, func(token string) bool {
		out = append(out, token)
		return true
	})
	return out
}

// ftsHasASCIIUpper reports whether s contains an ASCII uppercase letter, i.e.
// whether ftsToASCIILower would change anything.
func ftsHasASCIIUpper(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			return true
		}
	}
	return false
}

// ftsToASCIILower lowercases the ASCII letters in s, leaving every other byte
// (including all bytes of multi-byte UTF-8 runes, which are >= 0x80) untouched.
//
// This deliberately matches what the FTS tokenizer has always done — the
// original inline loop folded only 'A'-'Z', and ftsForEachToken folds only
// 'A'-'Z' — rather than what strings.ToLower would do, so it must not be
// reused anywhere a Unicode-aware fold is expected.
func ftsToASCIILower(s string) string {
	var sb strings.Builder
	sb.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		sb.WriteByte(c)
	}
	return sb.String()
}

// ftsStem applies simple suffix-stripping stemming.
//
// The seven recognized suffixes each end in a distinct byte ("ing"→g,
// "tion"→n, "ed"→d, "ly"→y, "er"→r, "est"→t, "s"→s), so switching on the
// word's last byte narrows the check to exactly one candidate instead of
// running up to seven strings.HasSuffix calls. Because the candidates are
// mutually exclusive, dropping the original loop's first-match-wins ordering
// cannot change which suffix is stripped. The shortest strippable form is
// len(suffix)+4 bytes (5, for "s"), so anything shorter exits immediately.
//
// This runs once per token of every indexed document and once per token of
// every row a scalar FTS_MATCH/FTS_RANK touches, which makes it one of the
// hottest functions in the whole FTS path.
func ftsStem(w string) string {
	if len(w) < 5 {
		return w
	}
	var suffix string
	switch w[len(w)-1] {
	case 'g':
		suffix = "ing"
	case 'n':
		suffix = "tion"
	case 'd':
		suffix = "ed"
	case 'y':
		suffix = "ly"
	case 'r':
		suffix = "er"
	case 't':
		suffix = "est"
	case 's':
		suffix = "s"
	default:
		return w
	}
	if len(w) > len(suffix)+3 && strings.HasSuffix(w, suffix) {
		return w[:len(w)-len(suffix)]
	}
	return w
}

// ─────────────────────────── BM25 Search ─────────────────────────────────────

const (
	bm25K1 = 1.2
	bm25B  = 0.75
)

// ─────────────────────────── FTS virtual table creation ──────────────────────

// executeCreateFTSTable creates the underlying physical table backing a
// CREATE VIRTUAL TABLE ... USING fts(...) declaration. FTS_SEARCH is
// index-free (see the document cache below), so nothing further needs
// registering here.
func executeCreateFTSTable(env ExecEnv, s *CreateTable) (*ResultSet, error) {
	// Build column definitions (all TEXT)
	cols := make([]storage.Column, len(s.FTSColumns))
	for i, cn := range s.FTSColumns {
		cols[i] = storage.Column{Name: cn, Type: storage.TextType}
	}

	t := storage.NewTable(s.Name, cols, false)
	return nil, env.db.Put(env.tenant, t)
}

// ─────────────────────────── Scalar FTS functions ────────────────────────────

// ftsSnippetOpts holds the display options for FTS_SNIPPET.
type ftsSnippetOpts struct {
	before    string
	after     string
	ellipsis  string
	maxTokens int
}

// parseFTSSnippetOpts reads the optional 3rd-6th arguments of FTS_SNIPPET.
func parseFTSSnippetOpts(env ExecEnv, ex *FuncCall, row Row) (ftsSnippetOpts, error) {
	opts := ftsSnippetOpts{before: "<b>", after: "</b>", ellipsis: "...", maxTokens: 20}
	optDefs := []struct {
		idx   int
		apply func(string)
	}{
		{2, func(v string) { opts.before = v }},
		{3, func(v string) { opts.after = v }},
		{4, func(v string) { opts.ellipsis = v }},
	}
	for _, d := range optDefs {
		if len(ex.Args) > d.idx {
			v, err := evalExpr(env, ex.Args[d.idx], row)
			if err == nil && v != nil {
				d.apply(valueText(v))
			}
		}
	}
	if len(ex.Args) >= 6 {
		v, err := evalExpr(env, ex.Args[5], row)
		if err == nil && v != nil {
			if n, _ := toInt(v); n > 0 {
				opts.maxTokens = n
			}
		}
	}
	return opts, nil
}

// evalFTSSnippet returns a highlighted snippet of text around matching terms.
func evalFTSSnippet(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) < 2 {
		return nil, fmt.Errorf("FTS_SNIPPET expects at least 2 arguments: (text, query[, before, after, ellipsis, max_tokens])")
	}
	textVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	queryVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	if textVal == nil || queryVal == nil {
		return nil, nil
	}

	opts, err := parseFTSSnippetOpts(env, ex, row)
	if err != nil {
		return nil, err
	}

	// Build highlight set from the parsed boolean query tree. Both the tree
	// (parseCachedFTSQuery) and the derived term set/wildcard-prefix list
	// (ftsCachedSnippetTermSet) are cached keyed by the query string, since
	// it's virtually always the same constant literal across every row of a
	// scan -- see fts_snippet_cache.go. querySet/wildcardPrefixes are shared,
	// read-only from here on.
	queryStr := ftsValueToString(queryVal)
	node := parseCachedFTSQuery(queryStr)
	set := ftsCachedSnippetTermSet(queryStr, node)
	querySet := set.terms
	wildcardPrefixes := set.wildcardPrefixes

	// isHighlighted checks if a word matches any positive query atom.
	isHighlighted := func(w string) bool {
		stemmed := ftsStem(strings.ToLower(w))
		if ftsHighlightToken(node, stemmed) {
			return true
		}
		if querySet[stemmed] {
			return true
		}
		for _, pfx := range wildcardPrefixes {
			if strings.HasPrefix(stemmed, pfx) {
				return true
			}
		}
		return false
	}

	return ftsSnippetWindow(ftsValueToString(textVal), opts, isHighlighted), nil
}

// Keep the preceding half-window in a ring. Once we find a hit, those
// words are known non-matches and can be copied without stemming again.
func ftsSnippetWindow(text string, opts ftsSnippetOpts, matches func(string) bool) string {
	half := opts.maxTokens / 2
	history := make([]string, 0, min(half, 16))
	oldest := 0
	var sb strings.Builder
	written := 0
	write := func(word string, highlight bool) {
		if written > 0 {
			sb.WriteByte(' ')
		}
		if highlight {
			sb.WriteString(opts.before)
		}
		sb.WriteString(word)
		if highlight {
			sb.WriteString(opts.after)
		}
		written++
	}
	for word := range strings.FieldsSeq(text) {
		hit := matches(word)
		if written == 0 {
			if !hit {
				if len(history) < half {
					history = append(history, word)
				} else if half > 0 {
					history[oldest] = word
					oldest++
					if oldest == half {
						oldest = 0
					}
				}
				continue
			}
			// Preserve the existing ellipses even when the window fits exactly.
			if len(history) == half {
				sb.WriteString(opts.ellipsis)
			}
			for _, w := range history[oldest:] {
				write(w, false)
			}
			for _, w := range history[:oldest] {
				write(w, false)
			}
		}
		write(word, hit)
		if written == opts.maxTokens {
			sb.WriteString(opts.ellipsis)
			break
		}
	}
	if written == 0 {
		// No hit. Replay only the leading window, without repeating matches.
		for word := range strings.FieldsSeq(text) {
			if written == opts.maxTokens {
				sb.WriteString(opts.ellipsis)
				break
			}
			write(word, false)
		}
	}
	return sb.String()
}

func ftsHighlightToken(node *ftsQueryNode, token string) bool {
	if node == nil {
		return false
	}
	switch node.op {
	case "TERM":
		return node.term == token
	case "PREFIX":
		return strings.HasPrefix(token, node.prefix)
	case "WILDCARD":
		return ftsWildcardMatch(node.pattern, token)
	case "PHRASE":
		for _, term := range node.phrase {
			if term == token {
				return true
			}
		}
	case "AND", "OR":
		return ftsHighlightToken(node.left, token) || ftsHighlightToken(node.right, token)
	}
	return false
}

// evalFTSHighlight is an alias for FTS_SNIPPET with a simpler 2-argument API.
// FTS_HIGHLIGHT(text, query [, before, after]) highlights all matching tokens.
func evalFTSHighlight(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	return evalFTSSnippet(env, ex, row)
}

// getFTSFunctions returns scalar FTS function handlers.
func getFTSFunctions() map[string]funcHandler {
	return map[string]funcHandler{
		"FTS_MATCH":      evalFTSMatch,
		"FTS_RANK":       evalFTSRank,
		"FTS_SNIPPET":    evalFTSSnippet,
		"FTS_HIGHLIGHT":  evalFTSHighlight,
		"BM25":           evalFTSRank, // alias
		"MATCH":          evalFTSMatch,
		"FTS_WORD_COUNT": evalFTSWordCount,
		"CONTAINS_ALL":   evalContainsAll,
		"CONTAINS_ANY":   evalContainsAny,
		"CONTAINS_SCORE": evalContainsScore,
	}
}

// ─────────────────────────── FTS boolean query parser ────────────────────────

// ftsQueryNode represents one node in a parsed boolean FTS query tree.
type ftsQueryNode struct {
	op      string   // "AND", "OR", "NOT", "TERM", "PHRASE", "PREFIX", "WILDCARD"
	term    string   // for TERM / PREFIX
	phrase  []string // for PHRASE (stemmed tokens)
	prefix  string   // for PREFIX (stem prefix without trailing *)
	pattern []ftsWildcardAtom
	left    *ftsQueryNode
	right   *ftsQueryNode
	operand *ftsQueryNode // for NOT

	// Precomputed BM25 inverse document frequencies, filled by ftsBindIDF for
	// the corpus-backed search path. IDF depends only on the term and the
	// corpus, so it is constant for a whole query — but it used to be looked up
	// through the ftsIDFLookup closure once per (term, document) pair, costing a
	// postings map lookup and a math.Log per call. On a 20k-document corpus that
	// is tens of thousands of redundant logarithms per query. Binding them once
	// turns the inner loop into a multiply.
	//
	// idfBound distinguishes "bound, and the weight really is 0" (a term absent
	// from the corpus) from "not bound".
	idfBound bool
	termIDF  float64   // TERM
	termIDFs []float64 // PHRASE / EXPANDED, parallel to phrase

	// Corpus term ids resolved alongside the IDF weights, so the per-document
	// hot loop compares int32s instead of hashing and comparing strings. -1
	// means the term is absent from the corpus.
	termID   int32   // TERM
	termIDNs []int32 // PHRASE / EXPANDED, parallel to phrase

	// orTerms caches this tree's ftsLiteralORTerms decomposition, filled once by
	// ftsParseQuery on the root it is about to return. orTermsComputed records
	// that the decomposition was attempted, so a false orTermsOK on a parse-time
	// root means "definitively not a literal OR tree" rather than "unknown".
	//
	// The scalar FTS_MATCH/FTS_RANK path tests this per row. Walking the tree
	// there instead would allocate a fresh term slice on every row (each OR
	// level appends its two sides into a new array), which would cancel out much
	// of what the allocation-free scan it selects is worth.
	//
	// Filled before the node is published to the query cache, so this never
	// mutates a shared tree — the invariant ftsBindIDF's doc comment relies on.
	// Read-only afterward: callers must never append to the returned slice.
	orTermsComputed bool
	orTermsOK       bool
	orTerms         []string

	// andTerms is orTerms' AND-tree counterpart: the positive leaf terms of a
	// query made solely of TERM nodes joined with AND (including a bare
	// implicit AND, e.g. "cat dog" — ftsParseAnd's default parse for any
	// plain multi-word query, and therefore the single most common shape
	// FTS_MATCH/FTS_RANK see in practice). Computed the same way and at the
	// same time as orTerms, so the scalar path can consult it without
	// allocating. ftsParseAnd always builds a strictly left-associated AND
	// chain (this grammar has no parentheses to produce any other shape —
	// see ftsLexQuery), and ftsLiteralANDTerms's recursion visits left before
	// right at every level, so andTerms is always in the query's left-to-right
	// term order. That matters beyond convenience: ftsScoreNode's "AND" case
	// sums left+right recursively, and floating-point addition is not
	// associative, so a rank fast path must reproduce that exact left-to-right
	// fold, not just the same set of terms in any order.
	andTermsComputed bool
	andTermsOK       bool
	andTerms         []string

	// orTermsBound caches the literal-OR term list ftsBindIDF already computed
	// (to build termIDNs/termIDFs below) on the synthesized OR node it
	// returns. ftsDisjunctionTopK reads this directly instead of re-deriving
	// the identical list via ftsLiteralORTerms's allocating tree recursion on
	// every disjunctive top-k query. Kept separate from orTerms/orTermsComputed
	// above (parse-time only, see ftsRootLiteralORTerms) so that function's
	// "a node synthesized elsewhere has no decomposition" contract for every
	// other caller stays exactly as documented.
	orTermsBound []string
}

type ftsWildcardAtom struct {
	rune rune
	kind uint8
}

const (
	ftsWildcardLiteral uint8 = iota
	ftsWildcardOne
	ftsWildcardMany
)

// ftsParseQuery converts a user query string into a boolean query tree.
// Supported syntax:
//
//	word         single term
//	"phrase"     exact phrase
//	word*        prefix wildcard
//	A AND B      conjunction
//	A OR B       disjunction
//	NOT A        negation
//	A B          implicit AND
func ftsParseQuery(query string) *ftsQueryNode {
	tokens := ftsLexQuery(query)
	if len(tokens) == 0 {
		return nil
	}
	node, _ := ftsParseOr(tokens, 0)
	if node != nil {
		// Decompose once here, while the tree is still private to this call, so
		// the per-row scalar path can consult it without allocating. See
		// ftsQueryNode.orTerms.
		node.orTerms, node.orTermsOK = ftsLiteralORTerms(node)
		node.orTermsComputed = true
		// See ftsQueryNode.andTerms.
		node.andTerms, node.andTermsOK = ftsLiteralANDTerms(node)
		node.andTermsComputed = true
	}
	return node
}

// ftsLexQuery tokenises the query string into atoms, preserving operators and phrases.
func ftsLexQuery(query string) []string {
	var tokens []string
	i := 0
	runes := []rune(query)
	for i < len(runes) {
		// Skip whitespace.
		if runes[i] == ' ' || runes[i] == '\t' {
			i++
			continue
		}
		// Quoted phrase.
		if runes[i] == '"' {
			j := i + 1
			for j < len(runes) && runes[j] != '"' {
				j++
			}
			if j < len(runes) {
				j++
			}
			tokens = append(tokens, string(runes[i:j]))
			i = j
			continue
		}
		// Word or operator (possibly ending with *).
		j := i
		for j < len(runes) && runes[j] != ' ' && runes[j] != '\t' && runes[j] != '"' {
			j++
		}
		tok := string(runes[i:j])
		if tok != "" {
			tokens = append(tokens, tok)
		}
		i = j
	}
	return tokens
}

// ftsParseOr parses OR-level expressions.
func ftsParseOr(tokens []string, pos int) (*ftsQueryNode, int) {
	left, pos := ftsParseAnd(tokens, pos)
	for pos < len(tokens) && strings.ToUpper(tokens[pos]) == "OR" {
		pos++
		right, newPos := ftsParseAnd(tokens, pos)
		pos = newPos
		left = &ftsQueryNode{op: "OR", left: left, right: right}
	}
	return left, pos
}

// ftsParseAnd parses AND-level expressions (explicit AND or implicit AND).
func ftsParseAnd(tokens []string, pos int) (*ftsQueryNode, int) {
	left, pos := ftsParseUnary(tokens, pos)
	for pos < len(tokens) {
		tok := tokens[pos]
		upper := strings.ToUpper(tok)
		if upper == "OR" {
			break
		}
		if upper == "AND" {
			pos++
		}
		// Anything else is implicit AND; don't advance pos.
		right, newPos := ftsParseUnary(tokens, pos)
		if newPos == pos {
			break // no progress, avoid infinite loop
		}
		pos = newPos
		left = &ftsQueryNode{op: "AND", left: left, right: right}
	}
	return left, pos
}

// ftsParseUnary parses NOT and atoms.
func ftsParseUnary(tokens []string, pos int) (*ftsQueryNode, int) {
	if pos >= len(tokens) {
		return nil, pos
	}
	if strings.ToUpper(tokens[pos]) == "NOT" {
		pos++
		operand, newPos := ftsParseAtom(tokens, pos)
		return &ftsQueryNode{op: "NOT", operand: operand}, newPos
	}
	return ftsParseAtom(tokens, pos)
}

// ftsParseAtom parses a single atom: TERM, PHRASE, PREFIX, or WILDCARD.
func ftsParseAtom(tokens []string, pos int) (*ftsQueryNode, int) {
	if pos >= len(tokens) {
		return nil, pos
	}
	tok := tokens[pos]
	// Skip bare operators that ended up here.
	upper := strings.ToUpper(tok)
	if upper == "AND" || upper == "OR" || upper == "NOT" {
		return nil, pos
	}

	pos++

	// Quoted phrase.
	if len(tok) >= 2 && tok[0] == '"' {
		inner := tok[1:]
		if len(inner) > 0 && inner[len(inner)-1] == '"' {
			inner = inner[:len(inner)-1]
		}
		stemmed := ftsTokenize(inner)
		return &ftsQueryNode{op: "PHRASE", phrase: stemmed}, pos
	}

	// Keep the original prefix fast path for the common "word*" spelling.
	// General wildcard terms below add * / % (zero or more characters) and
	// ? / _ (exactly one character), anywhere inside a token.
	if pfxRaw, ok := ftsSimplePrefix(tok); ok {
		pfx := strings.ToLower(pfxRaw)
		pfx = ftsStem(pfx) // stem the prefix
		return &ftsQueryNode{op: "PREFIX", prefix: pfx}, pos
	}
	if pattern, ok := ftsCompileWildcard(tok); ok {
		return &ftsQueryNode{op: "WILDCARD", pattern: pattern}, pos
	}

	// Plain term.
	stemmed := ftsTokenize(tok)
	term := tok
	if len(stemmed) == 1 {
		term = stemmed[0]
	} else if len(stemmed) == 0 {
		// Stop word or empty – still create node but with empty term.
		term = strings.ToLower(tok)
	}
	return &ftsQueryNode{op: "TERM", term: term}, pos
}

// ftsSimplePrefix recognizes the historically-supported unescaped "word*"
// form. Keeping it separate preserves stemming of the literal prefix while
// more general wildcard patterns operate on the already-normalized index
// tokens.
func ftsSimplePrefix(s string) (string, bool) {
	runes := []rune(s)
	if len(runes) < 2 || (runes[len(runes)-1] != '*' && runes[len(runes)-1] != '%') {
		return "", false
	}
	for i, r := range runes {
		if r == '\\' || ((r == '*' || r == '?' || r == '%' || r == '_') && i != len(runes)-1) {
			return "", false
		}
	}
	return string(runes[:len(runes)-1]), true
}

// ftsCompileWildcard compiles a token wildcard without regular expressions,
// so matching stays allocation-free in the FTS_SEARCH document loop.
// Backslash quotes the next rune. SQL LIKE aliases (% and _) are accepted in
// addition to the search-box spellings (* and ?).
func ftsCompileWildcard(s string) ([]ftsWildcardAtom, bool) {
	var atoms []ftsWildcardAtom
	escaped := false
	hasWildcard := false
	for _, r := range strings.ToLower(s) {
		if escaped {
			atoms = append(atoms, ftsWildcardAtom{rune: r, kind: ftsWildcardLiteral})
			escaped = false
			continue
		}
		if r == '\\' {
			escaped = true
			continue
		}
		switch r {
		case '*', '%':
			hasWildcard = true
			if len(atoms) == 0 || atoms[len(atoms)-1].kind != ftsWildcardMany {
				atoms = append(atoms, ftsWildcardAtom{kind: ftsWildcardMany})
			}
		case '?', '_':
			hasWildcard = true
			atoms = append(atoms, ftsWildcardAtom{kind: ftsWildcardOne})
		default:
			atoms = append(atoms, ftsWildcardAtom{rune: r, kind: ftsWildcardLiteral})
		}
	}
	if escaped {
		atoms = append(atoms, ftsWildcardAtom{rune: '\\', kind: ftsWildcardLiteral})
	}
	return atoms, hasWildcard
}

// ftsWildcardMatch matches one normalized token with the usual linear greedy
// glob algorithm. FTS index tokens are ASCII letters/digits by construction,
// so byte indexing is also character indexing and the hot document loop stays
// allocation-free.
func ftsWildcardMatch(pattern []ftsWildcardAtom, token string) bool {
	tokenPos, patternPos := 0, 0
	starPos, starTokenPos := -1, 0
	for tokenPos < len(token) {
		if patternPos < len(pattern) &&
			(pattern[patternPos].kind == ftsWildcardOne ||
				(pattern[patternPos].kind == ftsWildcardLiteral &&
					pattern[patternPos].rune == rune(token[tokenPos]))) {
			tokenPos++
			patternPos++
			continue
		}
		if patternPos < len(pattern) && pattern[patternPos].kind == ftsWildcardMany {
			starPos = patternPos
			patternPos++
			starTokenPos = tokenPos
			continue
		}
		if starPos >= 0 {
			starTokenPos++
			tokenPos = starTokenPos
			patternPos = starPos + 1
			continue
		}
		return false
	}
	for patternPos < len(pattern) && pattern[patternPos].kind == ftsWildcardMany {
		patternPos++
	}
	return patternPos == len(pattern)
}

// ─────────────────────────── Match / Score using query tree ──────────────────

// ftsQueryTerms collects all positive terms from a query tree for snippet highlighting.
func ftsQueryTerms(node *ftsQueryNode) map[string]bool {
	if node == nil {
		return nil
	}
	out := make(map[string]bool)
	ftsCollectTerms(node, out)
	return out
}

func ftsCollectTerms(node *ftsQueryNode, out map[string]bool) {
	if node == nil {
		return
	}
	switch node.op {
	case "TERM":
		out[node.term] = true
	case "PHRASE":
		for _, t := range node.phrase {
			out[t] = true
		}
	case "PREFIX":
		out[node.prefix+"*"] = true
	case "WILDCARD":
		// Highlighting uses the query tree directly for wildcard terms.
	case ftsExpandedOp:
		// A dictionary-resolved PREFIX/WILDCARD: its terms are literal, so they
		// can be highlighted directly.
		for _, t := range node.phrase {
			out[t] = true
		}
	case "NOT":
		// Don't highlight negated terms.
	case "AND", "OR":
		ftsCollectTerms(node.left, out)
		ftsCollectTerms(node.right, out)
	}
}

// ftsMatchNode evaluates a query tree node against a token frequency map and token list.
func ftsMatchNode(node *ftsQueryNode, freq map[string]int, tokens []string) bool {
	if node == nil {
		return false
	}
	switch node.op {
	case "TERM":
		return freq[node.term] > 0
	case "PREFIX":
		for tok := range freq {
			if strings.HasPrefix(tok, node.prefix) {
				return true
			}
		}
		return false
	case "WILDCARD":
		for tok := range freq {
			if ftsWildcardMatch(node.pattern, tok) {
				return true
			}
		}
		return false
	case ftsExpandedOp:
		// A PREFIX/WILDCARD already resolved against the corpus dictionary
		// (ftsExpandQuery): matching means the document holds one of those
		// terms. Equivalent to the two cases above — every document token is a
		// dictionary term — but it tests a short term list instead of scanning
		// the document's whole token set.
		for _, term := range node.phrase {
			if freq[term] > 0 {
				return true
			}
		}
		return false
	case "PHRASE":
		if len(node.phrase) == 0 {
			return true
		}
		return ftsPhraseMatch(node.phrase, tokens)
	case "AND":
		return ftsMatchNode(node.left, freq, tokens) && ftsMatchNode(node.right, freq, tokens)
	case "OR":
		return ftsMatchNode(node.left, freq, tokens) || ftsMatchNode(node.right, freq, tokens)
	case "NOT":
		return !ftsMatchNode(node.operand, freq, tokens)
	}
	return false
}

// ftsLiteralORTerms returns the positive leaf terms of a query made solely of
// TERM nodes joined with OR. That narrow form is common in type-ahead search
// and can be evaluated without constructing the token-frequency map required
// by the full FTS query language.
func ftsLiteralORTerms(node *ftsQueryNode) ([]string, bool) {
	if node == nil {
		return nil, false
	}
	switch node.op {
	case "TERM":
		return []string{node.term}, true
	case "OR":
		left, ok := ftsLiteralORTerms(node.left)
		if !ok {
			return nil, false
		}
		right, ok := ftsLiteralORTerms(node.right)
		if !ok {
			return nil, false
		}
		return append(left, right...), true
	default:
		return nil, false
	}
}

// ftsRootLiteralORTerms returns the literal-OR decomposition precomputed by
// ftsParseQuery for a tree root, without re-walking (and re-allocating) it.
//
// Only valid for a root obtained from ftsParseQuery/parseCachedFTSQuery: a node
// synthesized elsewhere (ftsExpandQuery, ftsBindIDF) has no decomposition
// recorded, and reports false here rather than being silently treated as "not
// an OR tree". Callers must treat the returned slice as read-only — it is
// shared by every caller holding the same cached tree.
func ftsRootLiteralORTerms(node *ftsQueryNode) ([]string, bool) {
	if node == nil || !node.orTermsComputed {
		return nil, false
	}
	return node.orTerms, node.orTermsOK
}

// ftsLiteralANDTerms is ftsLiteralORTerms' AND-tree counterpart: the positive
// leaf terms of a query made solely of TERM nodes joined with AND. This is
// the shape ftsParseAnd produces for any plain multi-word query (implicit
// AND is the default), so it is at least as common as the literal-OR shape
// above. The returned order is always the query's left-to-right term order —
// see ftsQueryNode.andTerms for why that matters to a rank fast path.
func ftsLiteralANDTerms(node *ftsQueryNode) ([]string, bool) {
	if node == nil {
		return nil, false
	}
	switch node.op {
	case "TERM":
		return []string{node.term}, true
	case "AND":
		left, ok := ftsLiteralANDTerms(node.left)
		if !ok {
			return nil, false
		}
		right, ok := ftsLiteralANDTerms(node.right)
		if !ok {
			return nil, false
		}
		return append(left, right...), true
	default:
		return nil, false
	}
}

// ftsRootLiteralANDTerms is ftsRootLiteralORTerms' AND-tree counterpart —
// same precomputed-at-parse-time contract, same "unbound node has no
// decomposition" rule, same read-only-slice requirement.
func ftsRootLiteralANDTerms(node *ftsQueryNode) ([]string, bool) {
	if node == nil || !node.andTermsComputed {
		return nil, false
	}
	return node.andTerms, node.andTermsOK
}

// ftsAnyLiteralTermMatch scans the same ASCII-token language as ftsTokenize,
// but never allocates a token slice or frequency map. The scanner is used only
// for literal OR queries, where seeing one matching token decides the result.
// Non-ASCII bytes are delimiters, exactly as ftsTokenize treats non-ASCII
// runes. Uppercase tokens take the small fallback allocation needed to fold
// them; typical indexed prose is already lowercase after normalization.
func ftsAnyLiteralTermMatch(text string, terms []string) bool {
	found := false
	ftsForEachToken(text, func(token string) bool {
		for _, term := range terms {
			if token == term {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

// ftsAllLiteralTermMatch is ftsAnyLiteralTermMatch's AND counterpart: true
// only once every term in terms has been seen at least once. Reproduces
// ftsMatchNode's AND case (freq[term] > 0 for every leaf, ANDed) exactly —
// a duplicate term in terms (an unusual but legal query like "cat AND cat")
// is satisfied by the same single token occurrence that satisfies every
// other occurrence of that term, matching freq[term] > 0's own indifference
// to how many times a term is asked about. Stops scanning as soon as every
// term is accounted for, same early-exit spirit as the OR version.
func ftsAllLiteralTermMatch(text string, terms []string) bool {
	if len(terms) == 0 {
		return true
	}
	seen := make([]bool, len(terms))
	remaining := len(terms)
	ftsForEachToken(text, func(token string) bool {
		for i, term := range terms {
			if !seen[i] && token == term {
				seen[i] = true
				remaining--
			}
		}
		return remaining > 0
	})
	return remaining == 0
}

// ftsForEachToken is the allocation-free streaming sibling of ftsTokenize.
// visit returns false to stop scanning early.
func ftsForEachToken(text string, visit func(string) bool) {
	for start := 0; start < len(text); {
		for start < len(text) && !ftsASCIITokenByte(text[start]) {
			start++
		}
		end := start
		hasUpper := false
		for end < len(text) && ftsASCIITokenByte(text[end]) {
			hasUpper = hasUpper || (text[end] >= 'A' && text[end] <= 'Z')
			end++
		}
		if start == end {
			continue
		}
		token := text[start:end]
		if hasUpper {
			buf := make([]byte, len(token))
			for i := range token {
				c := token[i]
				if c >= 'A' && c <= 'Z' {
					c += 'a' - 'A'
				}
				buf[i] = c
			}
			token = string(buf)
		}
		if len(token) > 1 && !ftsIsStopWord(token) {
			token = ftsStem(token)
			if !visit(token) {
				return
			}
		}
		start = end
	}
}

func ftsASCIITokenByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// ftsLiteralTermsRank evaluates the TERM/OR subset of FTS_RANK in one text
// pass, without a document-wide token slice or frequency map. counts is
// caller-owned scratch because the compiled ORDER BY scorer is private to one
// execution and can safely reuse it for every row.
func ftsLiteralTermsRank(text string, terms []string, counts []int) float64 {
	clear(counts)
	// Unlike ftsAnyLiteralTermMatch, which stops at the first hit, this must
	// visit every token to find the maximum term frequency. ftsForEachToken
	// folds case per token, so over a full pass it allocates one small string
	// for every capitalized word in the document — measured at 84 allocations
	// for a single paragraph of ordinary mixed-case prose. Folding the whole
	// text once up front collapses that to one allocation (and none at all for
	// an already-lowercase corpus), the same trade ftsTokenize makes.
	scan := text
	if ftsHasASCIIUpper(text) {
		scan = ftsToASCIILower(text)
	}
	ftsForEachToken(scan, func(token string) bool {
		for i, term := range terms {
			if token == term {
				counts[i]++
			}
		}
		return true
	})
	maxFrequency := 0
	for _, frequency := range counts {
		if frequency > maxFrequency {
			maxFrequency = frequency
		}
	}
	if maxFrequency == 0 {
		return 0
	}
	tf := float64(maxFrequency)
	// ftsScoreNode with normDocLen=1 and no IDF: the length-normalization
	// denominator reduces to tf+k1 because (1-b)+b == 1.
	return (tf * (bm25K1 + 1)) / (tf + bm25K1)
}

// ftsLiteralANDTermsRank is ftsLiteralTermsRank's AND-tree counterpart.
// Unlike OR (which takes the max of its branches, so only the single winning
// term's score is ever computed), ftsScoreNode's AND case sums every branch:
// summing this function's per-term scores in terms' order reproduces that
// sum exactly, because terms is always in left-to-right query order and
// ftsParseAnd always builds a strictly left-associated AND chain (see
// ftsQueryNode.andTerms) — the same left-to-right fold ftsScoreNode's
// recursion performs, bit for bit, not just the same value up to reordering.
// A duplicate term contributes its own term score once per occurrence in
// terms, matching ftsScoreNode's literal per-leaf summation for a query like
// "cat AND cat".
func ftsLiteralANDTermsRank(text string, terms []string, counts []int) float64 {
	clear(counts)
	// Same whole-text fold as ftsLiteralTermsRank and for the same reason:
	// this pass cannot stop early (every term's frequency is needed), so
	// per-token case folding would allocate repeatedly across the document.
	scan := text
	if ftsHasASCIIUpper(text) {
		scan = ftsToASCIILower(text)
	}
	ftsForEachToken(scan, func(token string) bool {
		for i, term := range terms {
			if token == term {
				counts[i]++
			}
		}
		return true
	})
	var sum float64
	for _, frequency := range counts {
		if frequency == 0 {
			continue
		}
		tf := float64(frequency)
		sum += (tf * (bm25K1 + 1)) / (tf + bm25K1)
	}
	return sum
}

// ftsPhraseMatch checks whether tokens contains phrase as a consecutive subsequence.
func ftsPhraseMatch(phrase, tokens []string) bool {
	if len(phrase) > len(tokens) {
		return false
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

const phraseMatchBonus = 1.5

// ftsIDFFunc looks up a term's inverse document frequency. nil means "no
// corpus stats available" (e.g. the standalone FTS_RANK/FTS_MATCH path),
// in which case term scores are left unweighted (IDF factor of 1).
type ftsIDFFunc func(term string) float64

// ftsSumMatchingTerms sums termScore over the frequency-map entries satisfying
// matches, in ascending term order.
//
// Sorting is not cosmetic. Summing float64 values while ranging over a Go map
// accumulates them in a randomized order, and float addition is not
// associative, so the same query over the same text used to produce scores that
// differed in their final bits from one call to the next — enough to reorder
// near-tied results and to make any threshold on the score unreliable. Ordering
// the terms makes the result reproducible.
//
// The corpus-backed search path does not reach this function: ftsExpandQuery
// resolves PREFIX/WILDCARD nodes against the dictionary once per query, which
// is both deterministic and far cheaper than a per-document scan. This path
// serves the single-text scalar functions (FTS_RANK/BM25), where there is no
// corpus dictionary to expand against.
func ftsSumMatchingTerms(freq map[string]int, termScore func(string, int) float64, matches func(string) bool) float64 {
	var matched []string
	for tok := range freq {
		if matches(tok) {
			matched = append(matched, tok)
		}
	}
	if len(matched) == 0 {
		return 0
	}
	if len(matched) > 1 {
		sort.Strings(matched)
	}
	var s float64
	for _, tok := range matched {
		s += termScore(tok, freq[tok])
	}
	return s
}

// ftsScoreNode computes a BM25-style score for a parsed query tree.
// normDocLen is the document length already normalized by the corpus
// average (docLen/avgdl); callers with no corpus (evalFTSRank) pass 1.0,
// meaning "assume average length", which reduces to no length penalty at
// all — unchanged from this function's pre-normalization behavior.
func ftsScoreNode(node *ftsQueryNode, freq map[string]int, normDocLen float64, idf ftsIDFFunc) float64 {
	if node == nil {
		return 0
	}
	// lengthNorm is the BM25 denominator's document-length component, identical
	// for every term in this document — hoisted out of termScore so it is
	// computed once per document rather than once per term.
	lengthNorm := bm25K1 * (1 - bm25B + bm25B*normDocLen)
	termScore := func(term string, f int) float64 {
		tf := float64(f)
		if tf == 0 {
			return 0
		}
		s := (tf * (bm25K1 + 1)) / (tf + lengthNorm)
		if idf != nil {
			s *= idf(term)
		}
		return s
	}
	// weightedScore is termScore with the term's IDF already resolved by
	// ftsBindIDF, which is the corpus-backed path's hot loop.
	// The operation order deliberately mirrors termScore's (divide, then scale by
	// IDF) rather than the more natural-looking weight*tf/denominator: float
	// multiplication is not associative, so reordering would shift scores in
	// their final bits and silently change result ordering for near-ties.
	weightedScore := func(weight float64, f int) float64 {
		tf := float64(f)
		if tf == 0 {
			return 0
		}
		s := (tf * (bm25K1 + 1)) / (tf + lengthNorm)
		return s * weight
	}
	switch node.op {
	case "TERM":
		if node.idfBound {
			return weightedScore(node.termIDF, freq[node.term])
		}
		return termScore(node.term, freq[node.term])
	case "PREFIX":
		return ftsSumMatchingTerms(freq, termScore, func(tok string) bool {
			return strings.HasPrefix(tok, node.prefix)
		})
	case "WILDCARD":
		return ftsSumMatchingTerms(freq, termScore, func(tok string) bool {
			return ftsWildcardMatch(node.pattern, tok)
		})
	case ftsExpandedOp:
		// Terms are pre-resolved and sorted, so this sums in a deterministic
		// order over the same (term, frequency) pairs the PREFIX/WILDCARD cases
		// above would visit. Absent terms score 0 and are skipped.
		var s float64
		if node.idfBound {
			for i, term := range node.phrase {
				if f := freq[term]; f > 0 {
					s += weightedScore(node.termIDFs[i], f)
				}
			}
			return s
		}
		for _, term := range node.phrase {
			if f := freq[term]; f > 0 {
				s += termScore(term, f)
			}
		}
		return s
	case "PHRASE":
		if len(node.phrase) == 0 {
			return 0
		}
		// Score as sum of term scores (phrase match bonus)
		var s float64
		if node.idfBound {
			for i, t := range node.phrase {
				s += weightedScore(node.termIDFs[i], freq[t])
			}
		} else {
			for _, t := range node.phrase {
				s += termScore(t, freq[t])
			}
		}
		return s * phraseMatchBonus // phrase match bonus
	case "AND":
		return ftsScoreNode(node.left, freq, normDocLen, idf) + ftsScoreNode(node.right, freq, normDocLen, idf)
	case "OR":
		l := ftsScoreNode(node.left, freq, normDocLen, idf)
		r := ftsScoreNode(node.right, freq, normDocLen, idf)
		if l > r {
			return l
		}
		return r
	case "NOT":
		return 0
	}
	return 0
}

// ─────────────────────────── Upgraded FTS_MATCH / FTS_RANK ───────────────────

// evalFTSMatch returns true if text matches the boolean query.
// Supports: terms, "phrases", prefix*, AND, OR, NOT.
func evalFTSMatch(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("FTS_MATCH expects 2 arguments: (text, query)")
	}
	textVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	queryVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	if textVal == nil || queryVal == nil {
		return false, nil
	}
	text := ftsValueToString(textVal)
	query := ftsValueToString(queryVal)

	// Parse before touching the text. The parse is cached, and a query that
	// yields no tree matches nothing, so tokenizing first meant every row of a
	// scan paid for a token slice and frequency map that were then thrown away.
	node := parseCachedFTSQuery(query)
	if node == nil {
		return false, nil
	}
	// A tree of TERMs joined only by OR — the shape ftsAutoOrExpand produces for
	// every natural-language RAG question — matches iff any token equals any
	// term, which ftsAnyLiteralTermMatch decides in one allocation-free pass.
	// ftsMatchNode would reach the identical verdict (TERM is freq[term] > 0, OR
	// is left||right) after building a token slice and a frequency map for the
	// whole text. exec_raw_filter.go already takes this path for a literal WHERE
	// FTS_MATCH it owns; doing it here covers every other position the function
	// can appear in — a SELECT list, a CASE, a WHERE over a join result.
	if terms, ok := ftsRootLiteralORTerms(node); ok {
		return ftsAnyLiteralTermMatch(text, terms), nil
	}
	// A tree of TERMs joined only by AND — the default parse for any plain
	// multi-word query ("cat dog" is implicit AND, per ftsParseAnd) and
	// therefore at least as common as the OR shape above. ftsMatchNode would
	// reach the identical verdict (every leaf's freq[term] > 0, ANDed) after
	// building the same token slice and frequency map; ftsAllLiteralTermMatch
	// decides it in one allocation-free pass instead.
	if terms, ok := ftsRootLiteralANDTerms(node); ok {
		return ftsAllLiteralTermMatch(text, terms), nil
	}

	tokens := ftsTokenize(text)
	freq := make(map[string]int, len(tokens))
	for _, t := range tokens {
		freq[t]++
	}
	return ftsMatchNode(node, freq, tokens), nil
}

// evalFTSRank computes a BM25-like score for text against a boolean query.
func evalFTSRank(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) < 2 {
		return nil, fmt.Errorf("FTS_RANK expects 2 arguments: (text, query)")
	}
	textVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	queryVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	if textVal == nil || queryVal == nil {
		return 0.0, nil
	}
	text := ftsValueToString(textVal)
	query := ftsValueToString(queryVal)

	// Parsed first for the same reason as in evalFTSMatch: the parse is cached,
	// and an unparseable query scores 0 regardless of the text.
	node := parseCachedFTSQuery(query)
	if node == nil {
		return 0.0, nil
	}
	// ftsLiteralTermsRank reproduces ftsScoreNode's arithmetic for a TERM/OR
	// tree exactly — OR takes the maximum of its branches, and the per-term
	// score is monotonic in term frequency, so the tree's score is the score of
	// the most frequent term — in one pass, with no token slice and no
	// frequency map. A text with no tokens leaves every count at 0 and yields
	// 0, matching the early return the slow path takes below.
	if terms, ok := ftsRootLiteralORTerms(node); ok {
		return ftsLiteralTermsRank(text, terms, make([]int, len(terms))), nil
	}
	// See evalFTSMatch: the AND shape is at least as common as OR, and
	// ftsLiteralANDTermsRank reproduces ftsScoreNode's AND-sum exactly (see
	// its own doc comment for why term order and left-to-right summation
	// both matter here, unlike the order-insensitive OR/max case above).
	if terms, ok := ftsRootLiteralANDTerms(node); ok {
		return ftsLiteralANDTermsRank(text, terms, make([]int, len(terms))), nil
	}

	// ftsScoreNode (unlike ftsMatchNode) never reads the ordered token slice —
	// its PHRASE case scores by freq alone, with no adjacency check — so
	// building one here via ftsTokenize only to discard it after populating
	// freq wasted a whole-text allocation on every non-literal-OR/AND query
	// (mixed AND/OR, PHRASE, PREFIX, WILDCARD, NOT). ftsForEachToken is the
	// same allocation-free scan ftsLiteralTermsRank already uses, folding the
	// whole text once up front for the same reason given there: this pass
	// can't stop early, so per-token folding would allocate repeatedly.
	scan := text
	if ftsHasASCIIUpper(text) {
		scan = ftsToASCIILower(text)
	}
	freq := make(map[string]int, 8)
	ftsForEachToken(scan, func(token string) bool {
		freq[token]++
		return true
	})
	if len(freq) == 0 {
		return 0.0, nil
	}
	// Use normalized doc length of 1.0 (standalone, no corpus avgdl to
	// normalize against) and no IDF weighting (no corpus to compute it from).
	return ftsScoreNode(node, freq, 1.0, nil), nil
}

// evalFTSWordCount returns the number of words in a text.
func evalFTSWordCount(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("FTS_WORD_COUNT expects 1 argument: (text)")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return 0, nil
	}
	return countWords(ftsValueToString(v)), nil
}

// ─────────────────────────── CONTAINS_ALL / CONTAINS_ANY / CONTAINS_SCORE ────
//
// These are a deliberately simpler sibling to FTS_MATCH/FTS_RANK: plain
// case-insensitive substring search over N literal terms, with no
// tokenizing, stemming, stop-word removal, or boolean query syntax. Useful
// for users who just want "does this text contain all/any of these words"
// without learning FTS_MATCH's query grammar, and for matching exact
// substrings (IDs, codes, numbers) that stemming would otherwise mangle.

// evalContainsTerms evaluates ex.Args[0] as the text and ex.Args[1:] as the
// literal terms, returning how many terms were found as a case-insensitive
// substring of text. ok is false when there weren't enough arguments to
// evaluate, or when text itself is nil; callers treat !ok as "no text" and
// return false/false/0 without erroring, matching evalFTSMatch's existing
// NULL-input convention.
func evalContainsTerms(env ExecEnv, ex *FuncCall, row Row) (matched int, ok bool, err error) {
	if len(ex.Args) < 2 {
		return 0, false, fmt.Errorf("%s expects at least 2 arguments: (text, term1[, term2, ...])", ex.Name)
	}
	textVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return 0, false, err
	}
	if textVal == nil {
		return 0, false, nil
	}
	text := strings.ToLower(ftsValueToString(textVal))
	for _, arg := range ex.Args[1:] {
		termVal, err := evalExpr(env, arg, row)
		if err != nil {
			return 0, false, err
		}
		if termVal == nil {
			continue
		}
		term := strings.ToLower(ftsValueToString(termVal))
		if strings.Contains(text, term) {
			matched++
		}
	}
	return matched, true, nil
}

// evalContainsAll returns true iff every term argument is found as a
// case-insensitive substring of text.
func evalContainsAll(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	matched, ok, err := evalContainsTerms(env, ex, row)
	if err != nil {
		return nil, err
	}
	if !ok {
		return false, nil
	}
	return matched == len(ex.Args)-1, nil
}

// evalContainsAny returns true iff at least one term argument is found as a
// case-insensitive substring of text.
func evalContainsAny(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	matched, ok, err := evalContainsTerms(env, ex, row)
	if err != nil {
		return nil, err
	}
	if !ok {
		return false, nil
	}
	return matched > 0, nil
}

// evalContainsScore returns how many of the given term arguments were found
// as a case-insensitive substring of text (0..N, N = number of term args).
// Intended for "ORDER BY CONTAINS_SCORE(...) DESC" ranking by how many
// search words matched.
func evalContainsScore(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	matched, ok, err := evalContainsTerms(env, ex, row)
	if err != nil {
		return nil, err
	}
	if !ok {
		return 0, nil
	}
	return matched, nil
}

// ─────────────────────────── FTS_SEARCH document cache ────────────────────────
//
// Unlike CREATE VIRTUAL TABLE ... USING fts, FTS_SEARCH is index-free: it
// scores directly against whatever table it's pointed at. Its scoring
// (ftsScoreNode) only needs per-document stats (term frequency + doc length),
// never corpus-wide IDF, so per-row tokenization can be cached and reused
// across repeated searches (e.g. a live search box re-querying per keystroke,
// or a dashboard) until the table is mutated. Mirrors the vecSearchColumnCache
// pattern in vector_search.go: keyed by (tenant, table, column set), and
// invalidated by table.Version.
// ftsCachedDoc describes one document as slices into the cache entry's shared
// arenas rather than as its own heap objects.
//
// It used to hold a freq map[string]int plus a tokens []string per document. That
// cost two allocations per document and made scoring the corpus a walk over
// thousands of independently allocated maps: profiling a RAG SELECT put 68% of
// its time in mapaccess1_faststr at roughly 110ns per lookup, which is far above
// the cost of hashing a short string — the lookups were missing cache on every
// probe. String keys also meant hashing and comparing bytes for a value the
// corpus already knows an integer for.
//
// Both are now runs inside per-entry arenas, so scoring successive documents
// walks memory sequentially and compares int32s:
//
//   - termStart/termCount index entry.docTermIDs and entry.docTermCounts, sorted
//     ascending by term ID so a term's frequency is a binary search.
//   - tokenStart/tokenCount index entry.docTokenIDs, in document order, which is
//     what phrase matching needs.
type ftsCachedDoc = storage.FTSDocument

type ftsDocCacheKey struct {
	tenant string
	table  string
	cols   string // sorted, comma-joined column indices
}

type ftsDocCacheEntry struct {
	table   *storage.Table
	version int
	docs    []ftsCachedDoc
	// avgDocLen and postings are corpus-wide BM25 statistics gathered for
	// free while building docs below (one pass, already touching every
	// token). avgDocLen normalizes each document's length so long documents
	// aren't penalized by their absolute token count; postings yields the
	// document frequency per term, which feeds IDF so rare terms outweigh
	// common ones.
	avgDocLen float64
	// postings maps each term to the ascending indices of the documents
	// containing it, and doubles as the corpus term dictionary. It replaces the
	// former docFreq map[string]int: a term's document frequency is exactly
	// len(postings[term]), because the build loop below visits each document
	// once and appends each of its distinct terms once.
	//
	// It serves two purposes beyond IDF. FTS_SEARCH derives a candidate row set
	// from it so documents that cannot match are never scored, and wildcards are
	// resolved against its key set once per query instead of against every token
	// of every document. See fts_index.go.
	postings map[string][]int32
	metadata *ftsCachedPostingMetadata
	numDocs  int

	// termIDs assigns each corpus term a dense integer id. Query terms are
	// resolved through it once per query (ftsBindIDF), after which every
	// per-document lookup compares int32s instead of hashing and comparing
	// strings.
	termIDs map[string]int32
	// docTermIDs/docTermCounts hold each document's distinct terms and their
	// frequencies, as one ascending run per document (see ftsCachedDoc).
	docTermIDs    []int32
	docTermCounts []int32
	// docTokenIDs holds each document's tokens in order, for phrase matching.
	docTokenIDs []int32
}

// Cache the headers for this index version without keeping a pointer to the
// live index, which can publish new headers when a table changes.
type ftsCachedPostingMetadata struct {
	lexiconOnce sync.Once
	lexicon     []string
	termNames   []string
	counts      map[string][]int32
	blocks      map[string][]storage.FTSPostingBlock
	dense       []storage.FTSPostingMetadata
}

// docFreq returns the number of documents containing term.
func (e ftsDocCacheEntry) docFreq(term string) int { return len(e.postings[term]) }

func (e *ftsDocCacheEntry) postingDetail(term string) storage.FTSPostingMetadata {
	if e.metadata == nil {
		return storage.FTSPostingMetadata{}
	}
	if e.metadata.dense == nil {
		return storage.FTSPostingMetadata{Counts: e.metadata.counts[term], Blocks: e.metadata.blocks[term]}
	}
	if id, ok := e.termIDs[term]; ok && id >= 0 && int(id) < len(e.metadata.dense) {
		return e.metadata.dense[id]
	}
	return storage.FTSPostingMetadata{}
}

// termFrequency returns how often the term with id appears in doc, or 0.
//
// The document's terms are a short ascending run, so this is a branchy binary
// search over contiguous int32s — a few cache-resident comparisons, against the
// pointer-chasing map probe it replaces.
func (e ftsDocCacheEntry) termFrequency(doc ftsCachedDoc, id int32) int {
	lo, hi := doc.TermStart, doc.TermStart+doc.TermCount
	for lo < hi {
		mid := (lo + hi) / 2
		switch v := e.docTermIDs[mid]; {
		case v < id:
			lo = mid + 1
		case v > id:
			hi = mid
		default:
			return int(e.docTermCounts[mid])
		}
	}
	return 0
}

// docTokens returns doc's token ids in document order.
func (e ftsDocCacheEntry) docTokens(doc ftsCachedDoc) []int32 {
	return e.docTokenIDs[doc.TokenStart : doc.TokenStart+doc.TokenCount]
}

// ftsDocCacheMaxEntries bounds the tokenized-document cache the same way the
// vector column cache is bounded: each entry pins a *storage.Table, so without
// a cap a long-running process that creates/drops many FTS-backed tables (or
// searches many distinct column sets) leaks one pinned table per orphaned key.
const ftsDocCacheMaxEntries = 256

type ftsDocCacheBuildCall struct{ done chan struct{} }

var (
	ftsDocCacheMu sync.RWMutex
	ftsDocCache   = make(map[ftsDocCacheKey]ftsDocCacheEntry)
	// ftsDocCacheSnapshot mirrors ftsDocCache for lock-free reads, mirroring
	// ftsPreparedQueryCacheSnapshot (fts_query_plan_cache.go) and
	// vecSearchColumnCacheSnapshot (vector_search.go). Together with the prepared
	// query plan cache this removes both of the RWMutex reads every hybrid RAG
	// question used to take before any actual retrieval work began.
	//
	// As with those caches, the mutex was never what made a cached entry valid —
	// the table-pointer and Version comparison against the entry is, and the
	// lock-free path performs it identically. Only the map lookup changes.
	ftsDocCacheSnapshot atomic.Pointer[map[ftsDocCacheKey]ftsDocCacheEntry]
	// ftsDocCacheBuilds coalesces concurrent cold reads for the same
	// tokenized document set. Without it, a request burst can make every
	// caller tokenize the whole corpus before one cache entry wins.
	ftsDocCacheBuilds = make(map[ftsDocCacheKey]*ftsDocCacheBuildCall)
	// ftsDocCacheBuildHook lets the focused coalescing test hold a leader
	// build long enough for followers to join. It is always nil in production.
	ftsDocCacheBuildHook func()
	// ftsDocCacheWaitHook lets that test observe followers after they have
	// joined an in-flight build. It is always nil in production.
	ftsDocCacheWaitHook func()
)

// purgeFTSCachesFor drops the tokenized-document cache for one table, called
// from DROP TABLE. Purging is always safe: the cache rebuilds lazily on the
// next FTS_SEARCH.
func purgeFTSCachesFor(tenant, table string) {
	if tenant == "" {
		tenant = "default"
	}
	ftsDocCacheMu.Lock()
	for k := range ftsDocCache {
		if k.tenant == tenant && k.table == table {
			delete(ftsDocCache, k)
		}
	}
	publishFTSDocCacheSnapshotLocked()
	ftsDocCacheMu.Unlock()
	purgeFTSPreparedQueryCachesFor(tenant, table)
}

func init() {
	empty := make(map[ftsDocCacheKey]ftsDocCacheEntry)
	ftsDocCacheSnapshot.Store(&empty)
}

// publishFTSDocCacheSnapshotLocked refreshes the lock-free snapshot from the
// authoritative ftsDocCache. Callers must hold ftsDocCacheMu and must call this
// after every mutation, insert and delete alike — a delete that skipped it
// would leave the lock-free fast path serving a purged table's tokenized
// corpus. Bounded by ftsDocCacheMaxEntries, so the copy is negligible next to
// the corpus tokenization that produced the entry.
func publishFTSDocCacheSnapshotLocked() {
	snap := make(map[ftsDocCacheKey]ftsDocCacheEntry, len(ftsDocCache))
	for k, v := range ftsDocCache {
		snap[k] = v
	}
	ftsDocCacheSnapshot.Store(&snap)
}

// deleteFTSDocCacheEntry removes one tokenized-document cache entry, keeping
// the lock-free snapshot in step. Tests use it to force the next FTS_SEARCH to
// rebuild or rehydrate; deleting straight out of the map would leave the
// snapshot still serving the entry, so the rebuild under test would never run.
func deleteFTSDocCacheEntry(key ftsDocCacheKey) {
	ftsDocCacheMu.Lock()
	delete(ftsDocCache, key)
	publishFTSDocCacheSnapshotLocked()
	ftsDocCacheMu.Unlock()
}

func ftsColsCacheKey(cols []int) string {
	if len(cols) == 1 {
		return strconv.Itoa(cols[0])
	}
	var b strings.Builder
	for i, c := range cols {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(c))
	}
	return b.String()
}

// ftsArenaEstimateAfter is the sample size before extrapolating arena capacity.
// The sequential builder waits for this many nonempty documents so sparse
// columns also contribute enough token counts to the estimate.
const ftsArenaEstimateAfter = 64

// ftsReserve returns s with capacity for at least want elements, preserving its
// contents and length. It is a no-op when the capacity already suffices.
func ftsReserve(s []int32, want int) []int32 {
	if want <= cap(s) {
		return s
	}
	grown := make([]int32, len(s), want)
	copy(grown, s)
	return grown
}

// ftsReserveDocArena projects the average number of entries per physical row,
// including rows where the indexed columns produced no tokens. Round once for
// the whole batch and keep 25% capacity for variation and later appends.
func ftsReserveDocArena(s []int32, coveredRows, tableRows int) []int32 {
	projected := int64(len(s)) * int64(tableRows) / int64(coveredRows)
	want := projected + projected/4
	if want > math.MaxInt32 {
		// Index offsets are int32. Let appends grow naturally when a skewed
		// sample predicts a size this index cannot represent.
		return s
	}
	return ftsReserve(s, int(want))
}

// ftsWriteValue appends v's default formatting to sb.
//
// The generic path is fmt.Fprintf(sb, "%v", v), which reflects on every value.
// Building the cache stringifies every searched column of every row, so for a
// corpus that is one reflective call per cell. These cases cover what storage
// actually holds in a text column and produce byte-identical output to %v; any
// other type still falls through to fmt.
func ftsWriteValue(sb *strings.Builder, v any) {
	switch t := v.(type) {
	case string:
		sb.WriteString(t)
	case int:
		sb.WriteString(strconv.Itoa(t))
	case int64:
		sb.WriteString(strconv.FormatInt(t, 10))
	case bool:
		if t {
			sb.WriteString("true")
		} else {
			sb.WriteString("false")
		}
	default:
		// float64 used to stay on the fmt path here, out of caution that %v's
		// shortest-'g' rules were hard to reproduce with strconv — getting it
		// wrong would silently change which tokens a numeric column
		// contributes. valueText (coerce.go) takes that fast path, and
		// TestValueTextMatchesSprintfFloatSweep pins it against fmt across
		// exponent thresholds, subnormals, non-finite values and ~30k
		// adjacent representable floats, so routing float64 through it is
		// safe. Remaining types still reach fmt inside valueText.
		sb.WriteString(valueText(v))
	}
}

// ftsValueToString formats v exactly as fmt.Sprintf("%v", v) would, for the
// column values passed to FTS_MATCH/FTS_RANK/FTS_SNIPPET/CONTAINS_*, all of
// which run per row. It is valueText — kept as a named alias because callers
// read as FTS code, and TestFTSValueToStringMatchesValueText pins the two
// (and ftsWriteValue) to the same output.
func ftsValueToString(v any) string {
	return valueText(v)
}

// Separate keys keep both in-memory and persisted indexes tied to their
// tokenizer. Every build path (parallel, append and change log) uses it.
type ftsTokenizer uint8

const (
	ftsDefault ftsTokenizer = iota
	ftsUnicode
)

// ftsVisitRowTokens streams columns in their indexed order. Tokenizing each
// separately is equivalent to joining them with a space, including phrase
// positions, and avoids allocating a combined document string.
func ftsVisitRowTokens(row []any, cols []int, visit func(string)) {
	ftsDefault.visitRowTokens(row, cols, visit)
}

func (tokenizer ftsTokenizer) visitRowTokens(row []any, cols []int, visit func(string)) {
	for _, ci := range cols {
		if ci >= len(row) || row[ci] == nil {
			continue
		}
		if tokenizer == ftsUnicode {
			ftsUnicodeTokens(valueText(row[ci]), visit)
			continue
		}
		ftsForEachToken(valueText(row[ci]), func(term string) bool {
			visit(term)
			return true
		})
	}
}

const (
	ftsPersistentFormat           = 2
	ftsDensePostingMetadataFormat = 3
)

// ftsPersistentUsable reports whether index can be maintained in place. The
// shape checks are O(1) and run on every call. The full validation walks every
// posting list, document and term (O(V+N)); it runs once per index object, after
// which Verified() holds until something that could damage the structure (a
// decode, a clone, a mutation that did not finish) resets it. Every in-place
// mutation below keeps the structure consistent by construction.
func ftsPersistentUsable(index *storage.FTSIndex, table *storage.Table) bool {
	if index == nil || index.BuiltRows > len(table.Rows) {
		return false
	}
	return ftsPersistentShapeUsable(index)
}

// ftsPersistentShapeUsable is ftsPersistentUsable without the requirement that
// the index covers no more rows than the table has: after a DELETE it does, and
// the change log says which of them are gone.
func ftsPersistentShapeUsable(index *storage.FTSIndex) bool {
	if index == nil || (index.Format != ftsPersistentFormat && index.Format != ftsDensePostingMetadataFormat) ||
		index.BuiltRows < 0 || len(index.Docs) != index.BuiltRows ||
		len(index.DocTermIDs) != len(index.DocTermCounts) ||
		(index.Format == ftsDensePostingMetadataFormat && len(index.PostingMetadata) != len(index.TermIDs)) ||
		(index.NumDocs > 0 && (index.Postings == nil || index.TermIDs == nil)) {
		return false
	}
	if index.Verified() {
		return true
	}
	if !ftsValidateStructure(index) {
		return false
	}
	index.SetVerified(true)
	return true
}

// ftsValidateStructure is the O(V+N) part of ftsPersistentUsable.
func ftsValidateStructure(index *storage.FTSIndex) bool {
	for term, rows := range index.Postings {
		metadata := index.PostingMetadataFor(term)
		if len(metadata.Counts) != len(rows) || len(metadata.Blocks) != (len(rows)+storage.FTSPostingBlockSize-1)/storage.FTSPostingBlockSize {
			return false
		}
	}
	for _, doc := range index.Docs {
		if doc.TermStart < 0 || doc.TermCount < 0 || int64(doc.TermStart)+int64(doc.TermCount) > int64(len(index.DocTermIDs)) ||
			doc.TokenStart < 0 || doc.TokenCount < 0 || int64(doc.TokenStart)+int64(doc.TokenCount) > int64(len(index.DocTokenIDs)) {
			return false
		}
	}
	for _, id := range index.TermIDs {
		if id < 0 || int(id) >= len(index.TermIDs) {
			return false
		}
	}
	return true
}

// rowTokensUnchanged reports whether tokenizing row over cols yields exactly
// the token sequence the index holds for it (old). A token whose term the index
// does not know yet counts as a change.
func (tokenizer ftsTokenizer) rowTokensUnchanged(index *storage.FTSIndex, row []any, cols []int, old storage.FTSDocument) bool {
	oldCount := 0
	var oldTokens []int32
	if old.Valid {
		oldCount = int(old.TokenCount)
		oldTokens = index.DocTokenIDs[old.TokenStart : old.TokenStart+old.TokenCount]
	}
	same := true
	pos := 0
	tokenizer.visitRowTokens(row, cols, func(term string) {
		if !same {
			return
		}
		id, ok := index.TermIDs[term]
		if !ok || pos >= oldCount || oldTokens[pos] != id {
			same = false
			return
		}
		pos++
	})
	return same && pos == oldCount
}

// ftsRefreshUpdatedRows applies UPDATE-only changes directly to a persistent
// index. Document arenas are append-only, but obsolete runs are unlinked from
// postings and counted for later compaction. It works on row positions as they
// are now. A DELETE shifts them, so followChanges first renumbers the index
// (ftsApplyRemovals) and hands this function the new positions of the rows that
// were updated; schema changes and deletes that cannot name their rows still
// rebuild.
func ftsRefreshUpdatedRows(table *storage.Table, cols []int, index *storage.FTSIndex, rows []int) {
	ftsDefault.refreshUpdatedRows(table, cols, index, rows)
}

func (tokenizer ftsTokenizer) refreshUpdatedRows(table *storage.Table, cols []int, index *storage.FTSIndex, rows []int) {
	// The dense term-name table is kept with the index; rebuilding it from the
	// TermIDs map on every call cost O(V) however few rows changed. Verified is
	// dropped while the structure is being edited and restored once it is whole.
	wasVerified := index.Verified()
	index.SetVerified(false)
	termNames := index.TermNames()
	changedTerms := make(map[string]bool)
	// Reuse per-document scratch space across the batch without retaining it
	// in the persistent index or sharing mutable buffers between queries.
	counts := make(map[int32]int32)
	var ids []int32
	for _, ri := range rows {
		if ri < 0 || ri >= len(table.Rows) || ri >= len(index.Docs) {
			continue
		}
		old := index.Docs[ri]
		// A row whose token sequence is unchanged (an UPDATE that rewrote the
		// text with itself, or one reported without a column set) needs no
		// posting edit and leaves no stale run behind.
		if tokenizer.rowTokensUnchanged(index, table.Rows[ri], cols, old) {
			continue
		}
		if old.Valid {
			for _, id := range index.DocTermIDs[old.TermStart : old.TermStart+old.TermCount] {
				if id >= 0 && int(id) < len(termNames) {
					term := termNames[id]
					changedTerms[term] = true
					posting := index.PostingMetadataFor(term)
					index.Postings[term], posting.Counts = ftsRemoveCountedPosting(index.Postings[term], posting.Counts, int32(ri))
					index.SetPostingMetadata(term, posting)
				}
			}
			index.TotalDocLen -= old.DocLen
			index.NumDocs--
			index.StaleTerms += int(old.TermCount)
			index.StaleTokens += int(old.TokenCount)
		}
		index.Docs[ri] = storage.FTSDocument{}

		clear(counts)
		tokenStart := int32(len(index.DocTokenIDs))
		tokenizer.visitRowTokens(table.Rows[ri], cols, func(term string) {
			id, ok := index.TermIDs[term]
			if !ok {
				id = int32(len(index.TermIDs))
				index.TermIDs[term] = id
				termNames = append(termNames, term)
			}
			counts[id]++
			index.DocTokenIDs = append(index.DocTokenIDs, id)
		})
		if len(counts) == 0 {
			continue
		}
		ids = ids[:0]
		for id := range counts {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		termStart := int32(len(index.DocTermIDs))
		for _, id := range ids {
			index.DocTermIDs = append(index.DocTermIDs, id)
			index.DocTermCounts = append(index.DocTermCounts, counts[id])
			term := termNames[id]
			changedTerms[term] = true
			posting := index.PostingMetadataFor(term)
			index.Postings[term], posting.Counts = ftsInsertCountedPosting(index.Postings[term], posting.Counts, int32(ri), counts[id])
			index.SetPostingMetadata(term, posting)
		}
		tokenCount := len(index.DocTokenIDs) - int(tokenStart)
		index.Docs[ri] = storage.FTSDocument{TermStart: termStart, TermCount: int32(len(ids)), TokenStart: tokenStart, TokenCount: int32(tokenCount), DocLen: float64(tokenCount), Valid: true}
		index.TotalDocLen += float64(tokenCount)
		index.NumDocs++
	}
	if index.NumDocs > 0 {
		index.AvgDocLen = index.TotalDocLen / float64(index.NumDocs)
	} else {
		index.AvgDocLen = 0
	}
	for term := range changedTerms {
		ftsRebuildPostingBlocks(index, term, 0)
	}
	index.SetTermNames(termNames)
	index.SetVerified(wasVerified)
	index.Version = table.Version
	index.StructVersion = table.StructVersion()
}

// ftsRefreshRowLimit is how many updated rows of an indexed column are applied
// to a persistent index in place; more are cheaper to rebuild. Per row the
// refresh re-tokenizes and moves every touched posting list (0.16 ms at 30k
// documents, 2-4 ms at 100k-1M), a rebuild costs a fixed amount per document, so
// the break-even sits near one to a few thousand rows whatever the table size
// (about 1700 at 30k documents of 150 tokens, 800 at 100k, 3-15k at 1M): a flat
// 1024 floor keeps moderate rewrites (a re-chunked batch of documents) cheap on
// mid-size tables, N/256 lets large tables patch more, and a small table never
// patches more than a quarter of itself.
func ftsRefreshRowLimit(tableRows int) int {
	return min(max(1024, tableRows/256), max(64, tableRows/4))
}

func ftsPersistentNeedsCompaction(index *storage.FTSIndex) bool {
	// A tiny index is cheaper to keep dense than to rebuild repeatedly during
	// a handful of edits. Once enough obsolete arena data has accumulated, the
	// 25% threshold bounds memory for update-heavy long-lived corpora.
	return (index.StaleTokens >= 1024 && index.StaleTokens*4 > len(index.DocTokenIDs)) ||
		(index.StaleTerms >= 512 && index.StaleTerms*4 > len(index.DocTermIDs))
}

func ftsCacheFromPersistent(table *storage.Table, index *storage.FTSIndex) ftsDocCacheEntry {
	return ftsDocCacheEntry{
		table: table, version: table.Version, docs: index.Docs,
		avgDocLen: index.AvgDocLen, postings: index.Postings, numDocs: index.NumDocs,
		metadata: &ftsCachedPostingMetadata{counts: index.PostingCounts, blocks: index.PostingBlocks, dense: index.PostingMetadata},
		termIDs:  index.TermIDs, docTermIDs: index.DocTermIDs,
		docTermCounts: index.DocTermCounts, docTokenIDs: index.DocTokenIDs,
	}
}

// ftsPostingBatch collects one term's appended rows before publishing them
// to the persisted string-keyed maps. A nil entry in the batch table means the
// term was untouched.
// The scratch lists borrow existing posting storage; the derived-table lock
// held by getFTSDocCache serializes extension and publication.
type ftsPostingBatch struct {
	rows   []int32
	counts []int32
	start  int
}

// ftsTermCounter counts one document's tokens per term id. A bulk extension
// (or a cold build, whose vocabulary starts empty) indexes it densely like a
// slice; a small extension of a large index uses a map, because a slice sized
// to the vocabulary would cost O(V) for a handful of new rows.
type ftsTermCounter struct {
	dense  []int32
	sparse map[int32]int32
}

func newFTSTermCounter(dense bool, terms int) ftsTermCounter {
	if dense {
		return ftsTermCounter{dense: make([]int32, terms)}
	}
	return ftsTermCounter{sparse: make(map[int32]int32)}
}

// addTerm registers one more term id (always len(TermIDs) at the time).
func (c *ftsTermCounter) addTerm() {
	if c.sparse == nil {
		c.dense = append(c.dense, 0)
	}
}

// inc counts one token of id and reports whether it was the first of this document.
func (c *ftsTermCounter) inc(id int32) (first bool) {
	if c.sparse == nil {
		c.dense[id]++
		return c.dense[id] == 1
	}
	n := c.sparse[id] + 1
	c.sparse[id] = n
	return n == 1
}

func (c *ftsTermCounter) get(id int32) int32 {
	if c.sparse == nil {
		return c.dense[id]
	}
	return c.sparse[id]
}

func (c *ftsTermCounter) clear(id int32) {
	if c.sparse == nil {
		c.dense[id] = 0
		return
	}
	delete(c.sparse, id)
}

// Large cold builds reuse dense term IDs for posting accumulation. Small
// extensions keep the map path to avoid vocabulary-sized posting scratch.
const ftsDensePostingMinRows = 64

// ftsExtendPersistent tokenizes only rows not yet covered by index. Callers
// use a fresh index after structural changes and reuse the existing one after
// append-only INSERTs, turning an O(table) rebuild into O(new rows).
func ftsExtendPersistent(table *storage.Table, cols []int, index *storage.FTSIndex) {
	ftsDefault.extendPersistent(table, cols, index)
}

func (tokenizer ftsTokenizer) extendPersistent(table *storage.Table, cols []int, index *storage.FTSIndex) {
	start := index.BuiltRows
	if start == len(table.Rows) && (index.Format == ftsPersistentFormat || index.Format == ftsDensePostingMetadataFormat) {
		index.Version = table.Version
		index.StructVersion = table.StructVersion()
		return
	}
	// A fresh index is built here from nothing and is whole when this returns;
	// an existing one keeps whatever verification it had. Either way it is not
	// verified while it is being edited.
	wasVerified := index.Verified() ||
		(index.BuiltRows == 0 && len(index.TermIDs) == 0 && len(index.Docs) == 0 && len(index.Postings) == 0)
	index.SetVerified(false)
	bulk := len(table.Rows)-start >= ftsDensePostingMinRows
	// A fresh large index can allocate postings exactly after counting them.
	// Existing indexes retain the append path and its incremental ownership.
	packed := bulk && start == 0 && len(index.TermIDs) == 0
	if !packed {
		if index.PostingMetadata == nil && index.PostingBlocks == nil {
			index.PostingBlocks = make(map[string][]storage.FTSPostingBlock)
		}
		if index.PostingMetadata == nil && index.PostingCounts == nil {
			index.PostingCounts = make(map[string][]int32)
		}
		if index.Postings == nil {
			index.Postings = make(map[string][]int32)
		}
	}
	if index.TermIDs == nil {
		index.TermIDs = make(map[string]int32)
	}
	if len(index.Docs) < len(table.Rows) {
		index.Docs = append(index.Docs, make([]storage.FTSDocument, len(table.Rows)-len(index.Docs))...)
	}
	if packed {
		if workers := ftsBuildWorkerCount(len(table.Rows)); workers > 1 {
			tokenizer.buildFreshParallel(table, cols, index, workers)
			index.Format = ftsDensePostingMetadataFormat
			index.Version = table.Version
			index.StructVersion = table.StructVersion()
			index.BuiltRows = len(table.Rows)
			index.SetVerified(wasVerified)
			return
		}
	}
	// The dense term-name table lives with the index (built once, appended to as
	// terms appear) instead of being rebuilt from the TermIDs map on every call.
	termNames := index.TermNames()
	var postingSizes []int
	var changedTerms map[string]int
	if !bulk {
		changedTerms = make(map[string]int)
	}
	// One pointer per term id (8 bytes each), grown as terms appear: indexing it is
	// a slice access per (document, term) and it costs a fraction of the old
	// vocabulary-sized slice of batch structs.
	var batches []*ftsPostingBatch
	if bulk && !packed {
		batches = make([]*ftsPostingBatch, len(index.TermIDs))
	}
	counts := newFTSTermCounter(bulk, len(index.TermIDs))
	var touched []int32
	for ri := start; ri < len(table.Rows); ri++ {
		tokenStart := int32(len(index.DocTokenIDs))
		touched = touched[:0]
		tokenCount := 0
		tokenizer.visitRowTokens(table.Rows[ri], cols, func(term string) {
			id, ok := index.TermIDs[term]
			if !ok {
				id = int32(len(index.TermIDs))
				index.TermIDs[term] = id
				termNames = append(termNames, term)
				counts.addTerm()
				if batches != nil {
					batches = append(batches, nil)
				}
				if packed {
					postingSizes = append(postingSizes, 0)
				}
			}
			if counts.inc(id) {
				touched = append(touched, id)
			}
			index.DocTokenIDs = append(index.DocTokenIDs, id)
			tokenCount++
		})
		if tokenCount == 0 {
			continue
		}
		slices.Sort(touched)
		termStart := int32(len(index.DocTermIDs))
		for _, id := range touched {
			count := counts.get(id)
			index.DocTermIDs = append(index.DocTermIDs, id)
			index.DocTermCounts = append(index.DocTermCounts, count)
			term := termNames[id]
			if packed {
				postingSizes[id]++
			} else if bulk {
				batch := batches[id]
				if batch == nil {
					batch = &ftsPostingBatch{rows: index.Postings[term], counts: index.PostingMetadataFor(term).Counts}
					batch.start = len(batch.rows)
					batches[id] = batch
				}
				batch.rows = append(batch.rows, int32(ri))
				batch.counts = append(batch.counts, count)
			} else {
				postings := index.Postings[term]
				// Rows are appended in physical order. A tail before this batch
				// means this is the term's first occurrence in the extension.
				if len(postings) == 0 || int(postings[len(postings)-1]) < start {
					changedTerms[term] = len(postings)
				}
				index.Postings[term] = append(postings, int32(ri))
				posting := index.PostingMetadataFor(term)
				posting.Counts = append(posting.Counts, count)
				index.SetPostingMetadata(term, posting)
			}
			counts.clear(id)
		}
		index.Docs[ri] = storage.FTSDocument{
			TermStart: termStart, TermCount: int32(len(touched)),
			TokenStart: tokenStart, TokenCount: int32(tokenCount),
			DocLen: float64(tokenCount), Valid: true,
		}
		index.TotalDocLen += float64(tokenCount)
		index.NumDocs++
		if index.NumDocs == ftsArenaEstimateAfter {
			index.DocTokenIDs = ftsReserveDocArena(index.DocTokenIDs, ri+1, len(table.Rows))
			index.DocTermIDs = ftsReserveDocArena(index.DocTermIDs, ri+1, len(table.Rows))
			index.DocTermCounts = ftsReserveDocArena(index.DocTermCounts, ri+1, len(table.Rows))
		}
	}
	if index.NumDocs > 0 {
		index.AvgDocLen = index.TotalDocLen / float64(index.NumDocs)
	}
	if packed {
		ftsBuildPackedPostings(index, termNames, postingSizes)
	} else if bulk {
		for id, batch := range batches {
			if batch == nil {
				continue
			}
			term := termNames[id]
			index.Postings[term] = batch.rows
			posting := index.PostingMetadataFor(term)
			posting.Counts = batch.counts
			index.SetPostingMetadata(term, posting)
			ftsRebuildPostingBlocks(index, term, batch.start)
		}
	} else {
		for term, start := range changedTerms {
			ftsRebuildPostingBlocks(index, term, start)
		}
	}
	index.SetTermNames(termNames)
	index.Format = ftsPersistentFormat
	if index.PostingMetadata != nil {
		index.Format = ftsDensePostingMetadataFormat
	}
	index.Version = table.Version
	index.StructVersion = table.StructVersion()
	index.BuiltRows = len(table.Rows)
	index.SetVerified(wasVerified)
}

// ftsBuildPackedPostings transposes fresh document runs into exact-sized
// posting storage. It consumes sizes as per-term write cursors. Each term
// owns a capacity-limited row, count and block slice of the backing arenas.
func ftsBuildPackedPostings(index *storage.FTSIndex, terms []string, sizes []int) {
	rows := make([]int32, len(index.DocTermIDs))
	counts := make([]int32, len(index.DocTermCounts))
	offset := 0
	blockCount := 0
	const blockSize = storage.FTSPostingBlockSize
	for id, size := range sizes {
		sizes[id] = offset
		offset += size
		blockCount += (size + blockSize - 1) / blockSize
	}
	for ri, doc := range index.Docs {
		for pos := doc.TermStart; pos < doc.TermStart+doc.TermCount; pos++ {
			id := index.DocTermIDs[pos]
			at := sizes[id]
			rows[at] = int32(ri)
			counts[at] = index.DocTermCounts[pos]
			sizes[id] = at + 1
		}
	}
	blocks := make([]storage.FTSPostingBlock, blockCount)
	index.Postings = make(map[string][]int32, len(terms))
	index.PostingCounts, index.PostingBlocks = nil, nil
	index.PostingMetadata = make([]storage.FTSPostingMetadata, len(terms))
	start, blockStart := 0, 0
	for id, term := range terms {
		end := sizes[id]
		termRows := rows[start:end:end]
		termCounts := counts[start:end:end]
		blockEnd := blockStart + (end-start+blockSize-1)/blockSize
		index.Postings[term] = termRows
		index.PostingMetadata[id] = storage.FTSPostingMetadata{
			Counts: termCounts,
			Blocks: ftsPostingBlocksFrom(index.Docs, termRows, termCounts, blocks[blockStart:blockEnd:blockEnd], 0),
		}
		start, blockStart = end, blockEnd
	}
}

// getFTSDocCache returns the tokenized documents (plus corpus-wide BM25
// stats) for the given column set, (re)building them if the table has
// changed since the last call.
func getFTSDocCache(tenant string, table *storage.Table, cols []int) ftsDocCacheEntry {
	return getFTSDocCacheKeyed(tenant, table, ftsColsCacheKey(cols), cols)
}

// currentFTSDocCache reads the shared document snapshot without starting a
// corpus build. The table identity and version must both match.
func currentFTSDocCache(key ftsDocCacheKey, table *storage.Table) (ftsDocCacheEntry, bool) {
	if snap := ftsDocCacheSnapshot.Load(); snap != nil {
		if e, ok := (*snap)[key]; ok && e.table == table && e.version == table.Version {
			return e, true
		}
	}
	return ftsDocCacheEntry{}, false
}

// getFTSDocCacheKeyed is getFTSDocCache with colsKey already computed by the
// caller. ftsSearchCandidates and ragFTSSearchCandidatesFiltered need the
// same (tenant, table, cols) cache-key identity here, in prepareFTSQuery's
// plan cache, and (filtered path only) in the filtered-query cache — so
// computing ftsColsCacheKey once and threading it through avoids rebuilding
// the identical key string two or three times per retrieval.
func getFTSDocCacheKeyed(tenant string, table *storage.Table, colsKey string, cols []int) ftsDocCacheEntry {
	return ftsDefault.docCache(tenant, table, colsKey, cols)
}

func (tokenizer ftsTokenizer) docCache(tenant string, table *storage.Table, colsKey string, cols []int) ftsDocCacheEntry {
	if tokenizer == ftsUnicode {
		colsKey = "unicode-v1:" + colsKey
	}
	key := ftsDocCacheKey{tenant: tenant, table: table.Name, cols: colsKey}

	// Lock-free fast path for the warm, unchanged corpus — the common case on
	// every repeated question. A miss (or a stale entry) falls through to the
	// locked path below, whose build-coalescing and persistent-index logic is
	// untouched. See publishFTSDocCacheSnapshotLocked.
	if e, ok := currentFTSDocCache(key, table); ok {
		return e
	}

	var call *ftsDocCacheBuildCall
	for {
		ftsDocCacheMu.RLock()
		if e, ok := ftsDocCache[key]; ok && e.table == table && e.version == table.Version {
			ftsDocCacheMu.RUnlock()
			return e
		}
		ftsDocCacheMu.RUnlock()

		ftsDocCacheMu.Lock()
		if e, ok := ftsDocCache[key]; ok && e.table == table && e.version == table.Version {
			ftsDocCacheMu.Unlock()
			return e
		}
		if call := ftsDocCacheBuilds[key]; call != nil {
			ftsDocCacheMu.Unlock()
			if ftsDocCacheWaitHook != nil {
				ftsDocCacheWaitHook()
			}
			<-call.done
			continue
		}
		call = &ftsDocCacheBuildCall{done: make(chan struct{})}
		ftsDocCacheBuilds[key] = call
		ftsDocCacheMu.Unlock()
		break
	}

	published := false
	defer func() {
		if published {
			return
		}
		ftsDocCacheMu.Lock()
		if ftsDocCacheBuilds[key] == call {
			delete(ftsDocCacheBuilds, key)
			close(call.done)
		}
		ftsDocCacheMu.Unlock()
	}()

	if ftsDocCacheBuildHook != nil {
		ftsDocCacheBuildHook()
	}

	// The lock is released by a deferred call: following a change edits the index in
	// place and a panic in there (a damaged index, say) is recovered further up and
	// must not leave the table's derived-data lock held. The half-edited index is
	// stamped as not current, so the next search rebuilds it.
	var names []string
	index := func() *storage.FTSIndex {
		table.DerivedLock()
		defer table.DerivedUnlock()
		index := table.FTSIndexes[key.cols]
		changed := false
		pending := index != nil && index.StructVersion != table.StructVersion()
		// An index that has to follow changes may cover more rows than the table has
		// (a DELETE removed some); the change log accounts for them below.
		usable := ftsPersistentUsable(index, table)
		if pending {
			usable = ftsPersistentShapeUsable(index)
		}
		if !usable {
			index = &storage.FTSIndex{}
			changed = true
		}
		if !changed && pending {
			// What happened to the rows this index covers: UPDATEs of an indexed text
			// column and DELETEs change it (rows whose delta names other columns, a
			// bookkeeping timestamp say, are not reported, so a touch batch of any size
			// costs nothing here). Anything the log cannot vouch for rebuilds.
			changes, ok := table.ChangesSince(index.StructVersion, index.BuiltRows, storage.ColumnMask(cols...))
			// Persistence needs the change mark even when nothing indexed changed,
			// because the stored index otherwise keeps an older stamp and a reopen
			// could no longer prove it current.
			index = tokenizer.followChanges(table, cols, index, changes, ok)
			changed = true
		}
		if changed || index.Version != table.Version || index.BuiltRows != len(table.Rows) {
			tokenizer.extendPersistent(table, cols, index)
			changed = true
		}
		if table.FTSIndexes == nil {
			table.FTSIndexes = make(map[string]*storage.FTSIndex)
		}
		table.FTSIndexes[key.cols] = index
		if changed {
			table.MarkFTSIndexesChanged()
		}
		if tokenizer == ftsUnicode {
			names = index.TermNames()
		}
		return index
	}()
	entry := ftsCacheFromPersistent(table, index)
	entry.metadata.termNames = names
	ftsDocCacheMu.Lock()
	if _, exists := ftsDocCache[key]; !exists {
		evictOverCap(ftsDocCache, ftsDocCacheMaxEntries)
	}
	ftsDocCache[key] = entry
	publishFTSDocCacheSnapshotLocked()
	delete(ftsDocCacheBuilds, key)
	close(call.done)
	published = true
	ftsDocCacheMu.Unlock()
	return entry
}

// ftsIDFLookup returns a BM25 IDF function (Robertson-Sparck Jones with the
// standard +1 smoothing, always positive) over one doc-cache snapshot's
// document frequencies.
func ftsIDFLookup(entry ftsDocCacheEntry) ftsIDFFunc {
	if entry.numDocs == 0 {
		return nil
	}
	n := float64(entry.numDocs)
	return func(term string) float64 {
		return ftsBM25IDF(n, entry.docFreq(term))
	}
}

func ftsBM25IDF(numDocs float64, df int) float64 {
	if df == 0 {
		return 0
	}
	return math.Log(1 + (numDocs-float64(df)+0.5)/(float64(df)+0.5))
}

// ftsAutoOrExpandStopWords holds the natural-language stopword list used by
// ftsAutoOrExpand. It intentionally duplicates (rather than reuses) the
// smaller ftsIsStopWord list above: it is tuned for FTS_MATCH/
// FTS_RANK's own tokenizer (which already strips punctuation and applies
// stemming), while this list targets raw natural-language questions/queries
// coming from RAG_SEARCH callers and additionally covers question words
// ("what", "how", ...) and a handful of German stopwords. This is now the only
// copy: cmd/ragdemo used to carry an identical list for its own hand-rolled
// FTS pass and now relies on RAG_SEARCH's auto_or_expand instead.
var ftsAutoOrExpandStopWords = map[string]bool{
	"a": true, "an": true, "and": true, "are": true, "as": true, "at": true,
	"be": true, "before": true, "can": true, "do": true, "does": true, "for": true,
	"from": true, "how": true, "i": true, "in": true, "is": true, "it": true,
	"of": true, "on": true, "or": true, "the": true, "this": true, "to": true,
	"what": true, "which": true, "with": true,
	"als": true, "auf": true, "das": true, "der": true, "die": true, "ein": true,
	"eine": true, "für": true, "fuer": true, "ich": true, "jede": true, "mit": true,
	"setze": true, "und": true, "wie": true,
}

// ftsAutoOrExpand turns a natural-language question into an explicit
// OR-joined FTS_SEARCH query. FTS_SEARCH treats adjacent terms as an implicit
// AND (see ftsParseAnd above), which is useful for search-box syntax but too
// strict for verbose natural-language queries — a single unmatched word
// (often a stopword) would otherwise sink the whole query to zero hits.
// Tokenizing on non-alphanumeric runes, dropping stopwords/duplicates, and
// OR-joining what remains turns "what is the capital of France" into
// "capital OR france", matching if any remaining content word matches.
func ftsAutoOrExpand(query string) string {
	fields := strings.FieldsFunc(strings.ToLower(query), func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9') &&
			r != '_' && r != '-' && r != '*' && r != '?' && r != '%' && r != '\\'
	})
	seen := make(map[string]bool)
	terms := make([]string, 0, len(fields))
	for _, field := range fields {
		// '-' and '?' are excluded from the FieldsFunc boundary above so a
		// deliberate mid-word wildcard survives (e.g. "wom?n", "well-known"),
		// but a leading/trailing '?' left over after splitting is virtually
		// always a natural-language question mark, not an intentional
		// single-character wildcard — the last word of "what's on the
		// menu?" would otherwise become "menu?", which ftsCompileWildcard
		// (fts.go) reads as "menu" plus exactly one more required
		// character, matching nothing (the indexed token is plain "menu")
		// and silently zeroing the keyword half of every hybrid score for
		// virtually any real question, since almost all of them end in "?".
		// '*'/'%'/'\\' are deliberately NOT trimmed here: unlike '?', they
		// essentially never occur as incidental natural-language
		// punctuation, so a trailing one is almost always an intentional
		// prefix wildcard (e.g. "program*") that auto-expand should
		// preserve verbatim into the OR-joined query.
		field = strings.Trim(field, "-?")
		if len([]rune(field)) < 2 || ftsAutoOrExpandStopWords[field] || seen[field] {
			continue
		}
		seen[field] = true
		terms = append(terms, field)
	}
	if len(terms) == 0 {
		return strings.TrimSpace(query)
	}
	return strings.Join(terms, " OR ")
}

// ─────────────────────────── FTS_SEARCH table-valued function ─────────────────

// ftsScored pairs a table row index with its computed relevance score.
type ftsScored struct {
	rowIdx int
	score  float64
}

// ftsScoredHeap is a bounded top-k selector mirroring vecScoredHeap in
// vector_search.go: rather than collecting every match and sorting the whole
// set (O(m log m) for m matches, most of which get discarded), it keeps only
// the k best candidates seen so far in a size-k heap, giving O(m log k). The
// heap root is the *worst* of the currently-kept k (lowest score, ties broken
// toward the higher rowIdx), so a new candidate only needs comparing against
// the root to decide whether it displaces the current worst entry.
type ftsScoredHeap []ftsScored

func (h ftsScoredHeap) Len() int { return len(h) }
func (h ftsScoredHeap) Less(i, j int) bool {
	if h[i].score == h[j].score {
		return h[i].rowIdx > h[j].rowIdx
	}
	return h[i].score < h[j].score
}
func (h ftsScoredHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

// ftsScoredHeapPush/Pop/Up/Down replicate container/heap's up/down algorithm
// directly on the concrete ftsScoredHeap type (see vecScoredHeapPush/Pop for
// the rationale: this avoids boxing every candidate through heap.Interface's
// `any` push/pop).
func ftsScoredHeapPush(h *ftsScoredHeap, v ftsScored) {
	*h = append(*h, v)
	ftsScoredHeapUp(*h, len(*h)-1)
}

func ftsScoredHeapPop(h *ftsScoredHeap) ftsScored {
	old := *h
	n := len(old) - 1
	old.Swap(0, n)
	ftsScoredHeapDown(old[:n], 0)
	v := old[n]
	*h = old[:n]
	return v
}

func ftsScoredHeapUp(h ftsScoredHeap, j int) {
	for {
		i := (j - 1) / 2
		if i == j || !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		j = i
	}
}

func ftsScoredHeapDown(h ftsScoredHeap, i0 int) {
	n := len(h)
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1
		if j2 := j1 + 1; j2 < n && h.Less(j2, j1) {
			j = j2
		}
		if !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		i = j
	}
}

// ftsScoredLess reports whether a outranks b: a strictly higher score wins,
// and on a tie the lower rowIdx wins (i.e. the earlier-seen row is kept),
// matching the order documents are scanned in cache.docs.
func ftsScoredLess(a, b ftsScored) bool {
	if a.score == b.score {
		return a.rowIdx < b.rowIdx
	}
	return a.score > b.score
}

// ftsPushTopK offers rowIdx/score into a size-k top-k heap, mirroring
// pushTopK in vector_search.go.
func ftsPushTopK(h *ftsScoredHeap, rowIdx int, score float64, k int) {
	if k <= 0 {
		return
	}
	if h.Len() < k {
		ftsScoredHeapPush(h, ftsScored{rowIdx: rowIdx, score: score})
		return
	}
	if h.Len() > 0 && ftsScoredLess(ftsScored{rowIdx: rowIdx, score: score}, (*h)[0]) {
		(*h)[0] = ftsScored{rowIdx: rowIdx, score: score}
		ftsScoredHeapDown(*h, 0)
	}
}

// ftsTopKFromHeap drains the heap into a slice ordered best-first (highest
// score first), mirroring topKFromHeap in vector_search.go: each pop removes
// the current worst remaining entry, so filling the output backwards leaves
// the best entry at index 0.
func ftsTopKFromHeap(h *ftsScoredHeap, k int) []ftsScored {
	if k > h.Len() {
		k = h.Len()
	}
	if k <= 0 {
		return nil
	}
	if k == h.Len() {
		// Pop already moves each worst entry to the end of the backing slice.
		// Draining the whole heap therefore sorts that storage best-first.
		rows := []ftsScored(*h)
		for h.Len() > 0 {
			ftsScoredHeapPop(h)
		}
		// Transfer ownership: a later push must not overwrite returned rows.
		*h = nil
		return rows
	}
	rows := make([]ftsScored, k)
	for i := k - 1; i >= 0; i-- {
		rows[i] = ftsScoredHeapPop(h)
	}
	return rows
}

// FTSSearchTableFunc implements FTS_SEARCH(table, query, k [, columns...]).
// Usage:
//
//	SELECT * FROM FTS_SEARCH('table_name', 'query text', 10)
//
// Returns all columns from the source table plus:
//
//	_fts_score – BM25 relevance score
//	_fts_rank  – 1-based rank (1 = most relevant)
type FTSSearchTableFunc struct{}

func (f *FTSSearchTableFunc) Name() string { return "FTS_SEARCH" }

func (f *FTSSearchTableFunc) ValidateArgs(args []Expr) error {
	if len(args) < 3 {
		return fmt.Errorf("FTS_SEARCH requires at least 3 arguments: (table, query, k)")
	}
	return nil
}

func (f *FTSSearchTableFunc) Execute(ctx context.Context, args []Expr, env ExecEnv, row Row) (*ResultSet, error) {
	if err := f.ValidateArgs(args); err != nil {
		return nil, err
	}
	table, results, err := ftsSearchTableCandidates(ctx, args, env, row)
	if err != nil {
		return nil, err
	}
	return materializeFTSCandidates(table, results), nil
}

func ftsSearchTableCandidates(ctx context.Context, args []Expr, env ExecEnv, row Row) (*storage.Table, []ftsScored, error) {
	tableVal, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, nil, fmt.Errorf("FTS_SEARCH table: %w", err)
	}
	tableName, ok := tableVal.(string)
	if !ok {
		return nil, nil, fmt.Errorf("FTS_SEARCH: table name must be a string")
	}

	queryVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, nil, fmt.Errorf("FTS_SEARCH query: %w", err)
	}
	query, ok := queryVal.(string)
	if !ok {
		return nil, nil, fmt.Errorf("FTS_SEARCH: query must be a string")
	}

	kVal, err := evalExpr(env, args[2], row)
	if err != nil {
		return nil, nil, fmt.Errorf("FTS_SEARCH k: %w", err)
	}
	k, err := toInt(kVal)
	if err != nil {
		return nil, nil, fmt.Errorf("FTS_SEARCH k: %w", err)
	}
	if k <= 0 {
		return nil, nil, fmt.Errorf("FTS_SEARCH: k must be > 0")
	}

	tenant := env.tenant
	if tenant == "" {
		tenant = "default"
	}
	table, err := env.db.Get(tenant, tableName)
	if err != nil {
		return nil, nil, fmt.Errorf("FTS_SEARCH: table %q not found: %w", tableName, err)
	}

	// Determine which columns to search: optional 4th+ args list column names.
	var searchCols []int
	if len(args) > 3 {
		for _, colArg := range args[3:] {
			cv, err := evalExpr(env, colArg, row)
			if err != nil {
				continue
			}
			cn, ok := cv.(string)
			if !ok {
				continue
			}
			idx, err := table.ColIndex(cn)
			if err == nil {
				searchCols = append(searchCols, idx)
			}
		}
	}
	if len(searchCols) == 0 {
		// Default: search every column — the whole row, not just TEXT/STRING
		// ones. Numeric IDs, dates, booleans, etc. are stringified the same
		// way an explicit column list would be, so e.g. an order number or
		// a status enum is findable without special-casing its type.
		for i := range table.Cols {
			searchCols = append(searchCols, i)
		}
	}
	results, err := ftsSearchCandidates(ctx, tenant, table, query, k, searchCols)
	return table, results, err
}

// ftsSearchCandidates performs lexical matching and BM25 ranking without
// copying source rows. RAG_SEARCH consumes this compact form directly; the
// public FTS_SEARCH table function materializes the same result afterward.
func ftsSearchCandidates(ctx context.Context, tenant string, table *storage.Table, query string, k int, searchCols []int) ([]ftsScored, error) {
	colsKey := ftsColsCacheKey(searchCols)
	cache := getFTSDocCacheKeyed(tenant, table, colsKey, searchCols)
	node, candidates := prepareFTSQueryKeyed(tenant, table, colsKey, query, cache)
	if node == nil {
		// Empty or all-stopword query matches nothing. Without this guard every
		// valid document scores 0 (ftsScoreNode(nil,...) == 0) and k arbitrary
		// rows would be injected into the caller's RAG context window.
		return nil, nil
	}

	restricted := !candidates.unrestricted && ftsCandidateScanIsCheaper(candidates.rows, len(cache.docs))
	// Bound terms and literal disjunctions can rank from postings even when
	// their query-derived candidate set is selective. Keep the scan for small
	// disjunctions where every matching row already fits in the result.
	if restricted && ftsCanRankPostings(node, k) && (node.op == "TERM" || k < len(candidates.rows)) {
		restricted = false
	}
	results, err := ftsScanTopK(ctx, cache, node, nil, candidates.rows, restricted, k)
	if err != nil {
		return nil, fmt.Errorf("FTS_SEARCH: %w", err)
	}
	return results, nil
}

func resolveProjectedFTSSearch(env ExecEnv, s *Select, fn TableFunction) ([]Row, error) {
	table, hits, err := projectedFTSCandidates(env, s, fn)
	if err != nil {
		return nil, err
	}
	return projectedFTSSourceRows(s, fn, table, hits), nil
}

func projectedFTSCandidates(env ExecEnv, s *Select, fn TableFunction) (*storage.Table, []ftsScored, error) {
	if f, ok := fn.(*fts5SearchFunc); ok {
		return f.searchCandidates(env.ctx, s.From.TableFunc.Args, env, nil)
	}
	if filtered, ok := fn.(*FTSSearchFilteredTableFunc); ok {
		return filtered.searchCandidates(env.ctx, s.From.TableFunc.Args, env, nil)
	}
	return ftsSearchTableCandidates(env.ctx, s.From.TableFunc.Args, env, nil)
}

func projectedFTSSourceRows(s *Select, fn TableFunction, table *storage.Table, hits []ftsScored) []Row {
	if rows := projectFTSSource(table, hits, s); rows != nil {
		return rows
	}
	return aliasRetrievalRows(fn, materializeFTSCandidates(table, hits), s.From.Alias)
}

var ftsSourceMetadata = []string{"_fts_score", "_fts_rank"}

const (
	ftsSourceScore = -1 - iota
	ftsSourceRank
)

func ftsProjectionValue(source []any, hit ftsScored, index, rank int) any {
	switch index {
	case ftsSourceScore:
		return hit.score
	case ftsSourceRank:
		return rank
	default:
		return source[index]
	}
}

func projectFTSSource(table *storage.Table, hits []ftsScored, s *Select) []Row {
	var scratch [8]retrievalSourceColumn
	cols := bindRetrievalSourceColumns(table, s, scratch[:0], ftsSourceMetadata, true)
	if cols == nil {
		return nil
	}
	rows := make([]Row, 0, len(hits))
	for rank, hit := range hits {
		source := table.Rows[hit.rowIdx]
		row := make(Row, len(cols))
		for _, col := range cols {
			if col.index >= len(source) {
				return nil
			}
			row[col.key] = ftsProjectionValue(source, hit, col.index, rank+1)
		}
		rows = append(rows, row)
	}
	return rows
}

func materializeFTSCandidates(table *storage.Table, results []ftsScored) *ResultSet {
	resultCols := make([]string, 0, len(table.Cols)+2)
	for _, c := range table.Cols {
		resultCols = append(resultCols, c.Name)
	}
	resultCols = append(resultCols, "_fts_score", "_fts_rank")

	rows := make([]Row, 0, len(results))
	for rank, sr := range results {
		// FTS_SEARCH feeds every hybrid RAG query. Pre-sizing the full hit row
		// avoids growing its map repeatedly for wide chunk schemas.
		r := make(Row, len(table.Cols)+2)
		for ci, c := range table.Cols {
			if ci < len(table.Rows[sr.rowIdx]) {
				r[c.Name] = table.Rows[sr.rowIdx][ci]
			}
		}
		r["_fts_score"] = sr.score
		r["_fts_rank"] = rank + 1
		rows = append(rows, r)
	}

	return &ResultSet{Cols: resultCols, Rows: rows}
}

func init() {
	RegisterTableFunc(&FTSSearchTableFunc{})
}

// ─────────────────────────── Helper ──────────────────────────────────────────

// colNames extracts column names from a []storage.Column.
func colNames(cols []storage.Column) []string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return names
}

func ftsRemoveCountedPosting(rows, counts []int32, row int32) ([]int32, []int32) {
	i := sort.Search(len(rows), func(i int) bool { return rows[i] >= row })
	if i == len(rows) || rows[i] != row {
		return rows, counts
	}
	copy(rows[i:], rows[i+1:])
	copy(counts[i:], counts[i+1:])
	return rows[:len(rows)-1], counts[:len(counts)-1]
}
func ftsInsertCountedPosting(rows, counts []int32, row, count int32) ([]int32, []int32) {
	i := sort.Search(len(rows), func(i int) bool { return rows[i] >= row })
	if i < len(rows) && rows[i] == row {
		counts[i] = count
		return rows, counts
	}
	rows = append(rows, 0)
	counts = append(counts, 0)
	copy(rows[i+1:], rows[i:])
	copy(counts[i+1:], counts[i:])
	rows[i] = row
	counts[i] = count
	return rows, counts
}

// Only a partial final block and appended blocks need rebuilding on INSERT.
// UPDATE can shift posting offsets, so affected terms rebuild from block zero.
func ftsRebuildPostingBlocks(index *storage.FTSIndex, term string, start int) {
	posting := index.PostingMetadataFor(term)
	posting.Blocks = ftsPostingBlocksFrom(index.Docs, index.Postings[term], posting.Counts, posting.Blocks, start)
	index.SetPostingMetadata(term, posting)
}

// ftsPostingBlocksFrom returns the block bounds of one posting list (rows with
// their counts) from the block holding entry start on; earlier blocks are taken
// from blocks as they are. It reads docs and writes only blocks (reused when it
// has the capacity), so lists can be processed concurrently.
func ftsPostingBlocksFrom(docs []storage.FTSDocument, rows, counts []int32, blocks []storage.FTSPostingBlock, start int) []storage.FTSPostingBlock {
	size := storage.FTSPostingBlockSize
	n := (len(rows) + size - 1) / size
	if cap(blocks) < n {
		next := make([]storage.FTSPostingBlock, n)
		copy(next, blocks)
		blocks = next
	} else {
		blocks = blocks[:n]
	}
	for b := start / size; b < n; b++ {
		block := storage.FTSPostingBlock{MinDocLen: math.Inf(1)}
		for i := b * size; i < min((b+1)*size, len(rows)); i++ {
			block.MaxFrequency = max(block.MaxFrequency, counts[i])
			// Document lengths are whole token counts, so a plain comparison is
			// math.Min without its NaN and signed-zero handling.
			if length := docs[rows[i]].DocLen; length < block.MinDocLen {
				block.MinDocLen = length
			}
		}
		blocks[b] = block
	}
	return blocks
}
