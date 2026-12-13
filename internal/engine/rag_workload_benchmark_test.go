package engine

// RAG-workload benchmarks.
//
// These differ from the pre-existing FTS/vector benchmarks in one way that
// matters: the corpus has a realistic *vocabulary distribution*. setupFTSPerfTable
// gives every document the identical body text, so every document matches every
// query and BM25 selectivity cannot be observed at all. Real RAG corpora are
// Zipf-distributed — a handful of words appear in nearly every chunk, while the
// terms users actually search for (identifiers, error codes, product names)
// appear in a tiny fraction of them.
//
// These fixtures cover selective and broad retrieval, warm serving, and cold
// construction. Cold benchmarks explicitly discard runtime retrieval caches;
// FTS rebuild measurements also discard the persistent derived index.

import (
	"context"
	"encoding/json"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const (
	ragBenchRows   = 20000 // chunks in the corpus
	ragBenchDims   = 96    // embedding dimensions
	ragBenchVocab  = 4000  // distinct vocabulary terms
	ragBenchTokens = 120   // tokens per chunk
)

// ragLCG is a deterministic linear congruential generator. The corpus must be
// byte-identical across runs and across machines for benchmark numbers to be
// comparable, which rules out math/rand's globally seeded source.
type ragLCG uint64

func (r *ragLCG) next() uint64 {
	*r = ragLCG(uint64(*r)*6364136223846793005 + 1442695040888963407)
	return uint64(*r >> 11)
}

func (r *ragLCG) intn(n int) int { return int(r.next() % uint64(n)) }

// ragVocabulary builds a Zipf-weighted term list. Term i has weight 1/(i+1),
// so term 0 lands in most documents and the tail terms land in very few — the
// distribution that makes BM25 IDF meaningful and that decides how much work a
// selective query *should* be able to skip.
func ragVocabulary() (terms []string, cumulative []float64) {
	terms = make([]string, ragBenchVocab)
	cumulative = make([]float64, ragBenchVocab)
	total := 0.0
	for i := 0; i < ragBenchVocab; i++ {
		terms[i] = "term" + strconv.Itoa(i)
		total += 1.0 / float64(i+1)
		cumulative[i] = total
	}
	for i := range cumulative {
		cumulative[i] /= total
	}
	return terms, cumulative
}

func ragPickTerm(cumulative []float64, u float64) int {
	lo, hi := 0, len(cumulative)-1
	for lo < hi {
		mid := (lo + hi) / 2
		if cumulative[mid] < u {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// ragBenchCorpus is the shared fixture: a chunk table shaped exactly like the
// schema docs/rag-guide.md recommends, including the chunk_id PRIMARY KEY that
// lets HYBRID_SEARCH detect its fusion identity automatically.
//
// Two term families are injected on top of the Zipf body text:
//
//   - "needle<N>" appears in exactly 3 chunks. This is the exact-identifier
//     query RAG systems rely on the lexical branch for (error codes, symbol
//     names) — the case where scanning the whole corpus is almost entirely
//     wasted work.
//   - the Zipf head terms appear in most chunks, giving the opposite extreme.
func ragBenchCorpus(tb testing.TB) *storage.DB {
	tb.Helper()

	terms, cumulative := ragVocabulary()
	db := storage.NewDB()
	table := storage.NewTable("rag_chunks", []storage.Column{
		{Name: "chunk_id", Type: storage.TextType, Constraint: storage.PrimaryKey},
		{Name: "doc_id", Type: storage.TextType},
		{Name: "chunk_index", Type: storage.IntType},
		{Name: "heading", Type: storage.TextType},
		{Name: "chunk_text", Type: storage.TextType},
		{Name: "search_text", Type: storage.TextType},
		{Name: "document_type", Type: storage.TextType},
		{Name: "quality", Type: storage.FloatType},
		{Name: "embedding", Type: storage.VectorType},
	}, false)

	rng := ragLCG(0x5EED)
	var sb strings.Builder
	docTypes := []string{"guide", "reference", "runbook", "faq"}

	table.Rows = make([][]any, 0, ragBenchRows)
	for i := 0; i < ragBenchRows; i++ {
		sb.Reset()
		for t := 0; t < ragBenchTokens; t++ {
			if t > 0 {
				sb.WriteByte(' ')
			}
			u := float64(rng.next()%1000000) / 1000000.0
			sb.WriteString(terms[ragPickTerm(cumulative, u)])
		}
		// Three chunks per needle, so each needle is present in 0.015% of the
		// corpus: selective enough that a full scan is ~6600x more work than
		// the answer requires.
		if i%3 == 0 && i/3 < 500 {
			sb.WriteString(" needle")
			sb.WriteString(strconv.Itoa(i / 3 % 167))
		}
		body := sb.String()

		vec := make([]float64, ragBenchDims)
		for d := 0; d < ragBenchDims; d++ {
			vec[d] = math.Sin(0.08*float64(i) + 0.17*float64(d))
		}

		table.Rows = append(table.Rows, []any{
			"chunk-" + strconv.Itoa(i),
			"doc-" + strconv.Itoa(i/12),
			i % 12,
			"Section " + strconv.Itoa(i%40),
			body,
			body,
			docTypes[i%len(docTypes)],
			0.5 + 0.5*math.Sin(float64(i)*0.03),
			vec,
		})
	}
	table.Version++
	if err := db.Put("default", table); err != nil {
		tb.Fatal(err)
	}
	return db
}

// ragBenchQueryVector returns a JSON-encoded query vector. VEC_SEARCH's arg
// parser accepts a JSON array string, which keeps these benchmarks free of
// driver-level parameter binding.
func ragBenchQueryVector(tb testing.TB) string {
	tb.Helper()
	q := make([]float64, ragBenchDims)
	for d := range q {
		q[d] = math.Cos(0.08*float64(d) + 0.5)
	}
	raw, err := json.Marshal(q)
	if err != nil {
		tb.Fatal(err)
	}
	return string(raw)
}

// runRAGBench executes sql repeatedly against a warm corpus. The first
// execution outside the timed loop warms the vector column cache and the
// tokenized-document cache, so the measurement reflects steady-state serving
// latency rather than one-off cache construction. Cold-start cost is measured
// separately by BenchmarkRAGFTSColdCache.
func runRAGBench(b *testing.B, db *storage.DB, sql string, wantRows int) {
	b.Helper()
	stmt := mustParse(sql)
	ctx := context.Background()

	rs, err := Execute(ctx, db, "default", stmt)
	if err != nil {
		b.Fatal(err)
	}
	if wantRows >= 0 && len(rs.Rows) != wantRows {
		b.Fatalf("warm-up returned %d rows, want %d", len(rs.Rows), wantRows)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rs, err := Execute(ctx, db, "default", stmt)
		if err != nil {
			b.Fatal(err)
		}
		if rs == nil {
			b.Fatal("nil result set")
		}
	}
}

// ─────────────────────────── end-to-end hybrid retrieval ───────────────────

// BenchmarkRAGHybridSearch measures the retriever docs/rag-guide.md recommends
// as the default: one vector pass plus one BM25 pass over 20k chunks, fused
// with RRF. This is the number a RAG serving deployment actually pays per
// question, and nothing in the repository measured it before.
func BenchmarkRAGHybridSearch(b *testing.B) {
	benchmarkRAGHybridCandidateWindow(b, 24)
}

func BenchmarkRAGHybridSearchWide(b *testing.B) {
	benchmarkRAGHybridCandidateWindow(b, 1024)
}

func benchmarkRAGHybridCandidateWindow(b *testing.B, candidateK int) {
	db := ragBenchCorpus(b)
	qv := ragBenchQueryVector(b)
	runRAGBench(b, db, `
		SELECT chunk_id, doc_id, chunk_text, _rrf_rank
		FROM HYBRID_SEARCH('rag_chunks', 'embedding', 'search_text',
			'term7 term23 term180 needle42', '`+qv+`', 6,
			'{"candidate_k":`+strconv.Itoa(candidateK)+`,"rrf_k":60,"metric":"cosine","index":"flat"}')
		ORDER BY _rrf_rank`, 6)
}

// BenchmarkRAGHybridSearchWithExpansion adds the neighbor-chunk expansion the
// guide recommends (one chunk before and after each hit), isolating what
// context expansion costs on top of retrieval.
func BenchmarkRAGHybridSearchWithExpansion(b *testing.B) {
	db := ragBenchCorpus(b)
	qv := ragBenchQueryVector(b)
	runRAGBench(b, db, `
		SELECT chunk_id, doc_id, chunk_index, chunk_text, _context_rank
		FROM HYBRID_SEARCH('rag_chunks', 'embedding', 'search_text',
			'term7 term23 term180 needle42', '`+qv+`', 6,
			'{"candidate_k":24,"rrf_k":60,"metric":"cosine","index":"flat",
			  "expand_before":1,"expand_after":1,
			  "doc_id_column":"doc_id","chunk_index_column":"chunk_index"}')
		ORDER BY _context_rank`, -1)
}

// BenchmarkRAGHybridSearchPreFilterSelective measures a realistic per-tenant
// or document-type restriction before retrieval. The corpus has four evenly
// distributed document types, so the pre-filter leaves one quarter of the
// vector rows and gives FTS a bounded row-ID set to intersect with postings.
//
// Keep this beside BenchmarkRAGHybridSearch: their comparison is the
// reproducible latency/allocations regression signal for the pre-filter path.
func BenchmarkRAGHybridSearchPreFilterSelective(b *testing.B) {
	db := ragBenchCorpus(b)
	table, err := db.Get("default", "rag_chunks")
	if err != nil {
		b.Fatal(err)
	}
	if err := table.CreateSecondaryIndex("idx_rag_chunks_document_type", []string{"document_type"}, false); err != nil {
		b.Fatal(err)
	}
	qv := ragBenchQueryVector(b)
	runRAGBench(b, db, `
		SELECT chunk_id, doc_id, chunk_text, _rrf_rank
		FROM HYBRID_SEARCH('rag_chunks', 'embedding', 'search_text',
			'term7 term23 term180 needle42', '`+qv+`', 6,
			'{"candidate_k":24,"rrf_k":60,"metric":"cosine","index":"flat",
			  "pre_filter":{"equals":{"document_type":"guide"}}}')
		ORDER BY _rrf_rank`, 6)
}

// BenchmarkRAGHybridSearchPreFilterWithExpansion guards the authorization-
// local context-index cache. The row filter is stable across iterations, so
// the first warm-up builds its neighbor topology and timed requests should not
// rescan/sort the 5k allowed chunks merely to expand the final hits.
func BenchmarkRAGHybridSearchPreFilterWithExpansion(b *testing.B) {
	db := ragBenchCorpus(b)
	table, err := db.Get("default", "rag_chunks")
	if err != nil {
		b.Fatal(err)
	}
	if err := table.CreateSecondaryIndex("idx_rag_chunks_document_type", []string{"document_type"}, false); err != nil {
		b.Fatal(err)
	}
	qv := ragBenchQueryVector(b)
	runRAGBench(b, db, `
		SELECT chunk_id, doc_id, chunk_index, chunk_text, _context_rank
		FROM HYBRID_SEARCH('rag_chunks', 'embedding', 'search_text',
			'term7 term23 term180 needle42', '`+qv+`', 6,
			'{"candidate_k":24,"rrf_k":60,"metric":"cosine","index":"flat",
			  "pre_filter":{"equals":{"document_type":"guide"}},
			  "expand_before":1,"expand_after":1,
			  "doc_id_column":"doc_id","chunk_index_column":"chunk_index"}')
		ORDER BY _context_rank`, -1)
}

// BenchmarkRAGVectorOnly guards against candidate over-fetch in the composed
// retriever. With no lexical list to fuse, RAG_SEARCH should rank exactly k
// vectors rather than its hybrid default of 4*k.
func BenchmarkRAGVectorOnly(b *testing.B) {
	db := ragBenchCorpus(b)
	qv := ragBenchQueryVector(b)
	runRAGBench(b, db, `
		SELECT chunk_id, _vec_rank
		FROM RAG_SEARCH('rag_chunks', 'embedding', '`+qv+`', 6,
			'{"metric":"cosine","index":"flat"}')`, 6)
}

// BenchmarkRAGVecSearchBranch and BenchmarkRAGFTSSearchBranch measure each
// half of the hybrid query in isolation. RAG_SEARCH overlaps both passes, so
// their sum is not the end-to-end hybrid serving latency.
func BenchmarkRAGVecSearchBranch(b *testing.B) {
	db := ragBenchCorpus(b)
	qv := ragBenchQueryVector(b)
	runRAGBench(b, db, `
		SELECT chunk_id, _vec_rank
		FROM VEC_SEARCH('rag_chunks', 'embedding', '`+qv+`', 24, 'cosine', 'flat')`, 24)
}

func BenchmarkRAGFTSSearchBranch(b *testing.B) {
	db := ragBenchCorpus(b)
	runRAGBench(b, db, `
		SELECT chunk_id, _fts_rank
		FROM FTS_SEARCH('rag_chunks',
			'term7 OR term23 OR term180 OR needle42', 24, 'search_text')`, 24)
}

func BenchmarkRAGFTSDisjunctionWide(b *testing.B) {
	benchmarkRAGFTSDisjunctionWide(b, "term7 OR term23 OR term180 OR needle42")
}

func BenchmarkRAGFTSDisjunctionWideSinglePosting(b *testing.B) {
	benchmarkRAGFTSDisjunctionWide(b, "term7 OR missingterm")
}

func benchmarkRAGFTSDisjunctionWide(b *testing.B, query string) {
	const tenant, name, k = "default", "rag_chunks", 1024
	db := ragBenchCorpus(b)
	b.Cleanup(func() {
		purgeFTSCachesFor(tenant, name)
		_ = db.Close()
	})
	table, err := db.Get(tenant, name)
	if err != nil {
		b.Fatal(err)
	}
	cache := getFTSDocCache(tenant, table, []int{5})
	node, _ := prepareFTSQuery(tenant, table, []int{5}, query, cache)
	b.ReportAllocs()
	for b.Loop() {
		hits, err := ftsDisjunctionTopK(b.Context(), cache, node, k, nil)
		if err != nil || len(hits) != k {
			b.Fatalf("FTS disjunction returned %d hits: %v", len(hits), err)
		}
	}
}

func BenchmarkRAGFTSSelectiveOR(b *testing.B) {
	db := ragBenchCorpus(b)
	b.Cleanup(func() { _ = db.Close() })
	runRAGBench(b, db, `
		SELECT chunk_id, _fts_score
		FROM FTS_SEARCH('rag_chunks',
			'term100 OR term200 OR term300 OR needle42', 24, 'search_text')`, 24)
}

// ─────────────────────────── lexical selectivity ───────────────────────────

// BenchmarkRAGFTSSelectiveTerm queries a term present in exactly 3 of 20000
// chunks — the exact-identifier lookup hybrid retrieval exists to support.
// The warm query uses the postings index; initial tokenization is measured
// separately by BenchmarkRAGFTSColdCache.
func BenchmarkRAGFTSSelectiveTerm(b *testing.B) {
	db := ragBenchCorpus(b)
	runRAGBench(b, db, `
		SELECT chunk_id, _fts_score
		FROM FTS_SEARCH('rag_chunks', 'needle42', 10, 'search_text')`, 3)
}

// BenchmarkRAGFTSCommonTerm queries the head of the Zipf distribution, which
// appears in most chunks. This broad posting list is the control for selective
// queries; conservative block bounds may still avoid scoring some documents.
func BenchmarkRAGFTSCommonTerm(b *testing.B) {
	db := ragBenchCorpus(b)
	runRAGBench(b, db, `
		SELECT chunk_id, _fts_score
		FROM FTS_SEARCH('rag_chunks', 'term0', 10, 'search_text')`, 10)
}

// BenchmarkRAGFTSPrefixWildcard measures a prefix wildcard, which must expand
// against the term dictionary rather than a single term.
func BenchmarkRAGFTSPrefixWildcard(b *testing.B) {
	db := ragBenchCorpus(b)
	runRAGBench(b, db, `
		SELECT chunk_id, _fts_score
		FROM FTS_SEARCH('rag_chunks', 'needle4*', 10, 'search_text')`, 10)
}

// BenchmarkRAGFTSPhrase measures a quoted phrase, which needs positional
// verification and not just term frequencies.
func BenchmarkRAGFTSPhrase(b *testing.B) {
	db := ragBenchCorpus(b)
	runRAGBench(b, db, `
		SELECT chunk_id, _fts_score
		FROM FTS_SEARCH('rag_chunks', '"term0 term1"', 10, 'search_text')`, -1)
}

// ─────────────────────────── cold-start cost ───────────────────────────────

// BenchmarkRAGFTSColdCache measures a first query with no FTS index. Clearing
// only the table version is insufficient: persistent indexes survive that and
// make later iterations rehydrate rather than tokenize the corpus.
func BenchmarkRAGFTSColdCache(b *testing.B) {
	db := ragBenchCorpus(b)
	b.Cleanup(func() { _ = db.Close() })
	table, err := db.Get("default", "rag_chunks")
	if err != nil {
		b.Fatal(err)
	}
	stmt := mustParse(`
		SELECT chunk_id FROM FTS_SEARCH('rag_chunks', 'needle42', 10, 'search_text')`)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		resetColdFTSBenchmark(table)
		b.StartTimer()
		if _, err := Execute(ctx, db, "default", stmt); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRAGVecColdCache rebuilds the vector cache from source data. A
// version bump alone would allow reuse of unchanged contiguous segments.
func BenchmarkRAGVecColdCache(b *testing.B) {
	db := ragBenchCorpus(b)
	b.Cleanup(func() { _ = db.Close() })
	table, err := db.Get("default", "rag_chunks")
	if err != nil {
		b.Fatal(err)
	}
	qv := ragBenchQueryVector(b)
	stmt := mustParse(`
		SELECT chunk_id FROM VEC_SEARCH('rag_chunks', 'embedding', '` + qv + `', 24, 'cosine', 'flat')`)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		purgeVectorCachesFor("default", table.Name)
		purgeVecQueryCacheFor("default", table.Name)
		b.StartTimer()
		if _, err := Execute(ctx, db, "default", stmt); err != nil {
			b.Fatal(err)
		}
	}
}

// ─────────────────────────── cache footprint ───────────────────────────────

// TestRAGCacheFootprint is a measurement, not an assertion: it reports how much
// heap the two retrieval caches retain for one 20k-chunk corpus, so the memory
// cost per chunk is a known number rather than an assumption. Run with
// -run TestRAGCacheFootprint -v.
func TestRAGCacheFootprint(t *testing.T) {
	if testing.Short() {
		t.Skip("footprint measurement allocates a full corpus")
	}
	db := ragBenchCorpus(t)
	ctx := context.Background()

	measure := func(label, sql string) {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		if _, err := Execute(ctx, db, "default", mustParse(sql)); err != nil {
			t.Fatal(err)
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		delta := int64(after.HeapAlloc) - int64(before.HeapAlloc)
		t.Logf("%s: heap delta %+d bytes (%.1f bytes/chunk over %d chunks)",
			label, delta, float64(delta)/float64(ragBenchRows), ragBenchRows)
	}

	measure("FTS document cache", `
		SELECT chunk_id FROM FTS_SEARCH('rag_chunks', 'needle42', 10, 'search_text')`)
	measure("vector column cache", `
		SELECT chunk_id FROM VEC_SEARCH('rag_chunks', 'embedding', '`+ragBenchQueryVector(t)+`', 10, 'cosine', 'flat')`)
}

// A reranker consumes IDs and ranks from a wider candidate window without
// retrieving chunk bodies or embeddings.
func BenchmarkRAGCandidateProjection(b *testing.B) {
	db := ragBenchCorpus(b)
	b.Cleanup(func() { _ = db.Close() })
	qv := ragBenchQueryVector(b)
	for _, tc := range []struct{ name, sql string }{
		{"vector", "SELECT chunk_id, _vec_rank FROM RAG_SEARCH('rag_chunks','embedding','" + qv + "',128)"},
		{"hybrid", "SELECT chunk_id, _rrf_rank FROM HYBRID_SEARCH('rag_chunks','embedding','search_text','term7','" + qv + "',128) ORDER BY _rrf_rank"},
		{"scores", "SELECT h.chunk_id, h._vec_distance, h._fts_score, h._rrf_score, h._rrf_rank FROM HYBRID_SEARCH('rag_chunks','embedding','search_text','needle42','" + qv + "',128) AS h ORDER BY h._rrf_rank"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			runRAGBench(b, db, tc.sql, 128)
		})
	}
}
