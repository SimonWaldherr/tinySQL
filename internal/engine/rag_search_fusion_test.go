package engine

import (
	"math"
	"math/rand"
	"reflect"
	"sort"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// TestRAGFuseCandidatesNativeRows verifies the compact row-ID fusion path
// directly. End-to-end RAG_SEARCH tests cover SQL parsing and branch
// execution; this pins the important RRF invariants that let the hot path
// avoid materializing the two intermediate candidate result sets.
func TestRAGFuseCandidatesNativeRows(t *testing.T) {
	table := &storage.Table{
		Cols: []storage.Column{
			{Name: "id", Type: storage.IntType},
			{Name: "body", Type: storage.TextType},
		},
		Rows: [][]any{
			{0, "zero"},
			{1, "one"},
			{2, "two"},
			{3, "three"},
		},
	}

	// Row 1 is retrieved by both branches; its combined score must outrank
	// the vector-only row 3 and FTS-only row 2. The candidate slices already
	// carry best-first ranks, as vecSearchCandidates/ftsSearchCandidates do.
	got := ragFuseCandidates(table,
		[]vecScoredRow{{rowIdx: 3, distance: 0.1}, {rowIdx: 1, distance: 0.2}},
		[]ftsScored{{rowIdx: 1, score: 4.0}, {rowIdx: 2, score: 3.0}},
		"cosine", 60, 3,
	)
	if len(got.Rows) != 3 {
		t.Fatalf("fused row count = %d, want 3", len(got.Rows))
	}
	for i, wantID := range []int{1, 3, 2} {
		if gotID, ok := got.Rows[i]["id"].(int); !ok || gotID != wantID {
			t.Fatalf("row %d id = %v, want %d; rows=%#v", i, got.Rows[i]["id"], wantID, got.Rows)
		}
		if gotRank := got.Rows[i]["_rrf_rank"]; gotRank != i+1 {
			t.Errorf("row %d _rrf_rank = %v, want %d", i, gotRank, i+1)
		}
	}

	both := got.Rows[0]
	if both["_vec_rank"] != 2 || both["_fts_rank"] != 1 {
		t.Errorf("row retrieved by both branches has ranks vec=%v fts=%v, want 2/1", both["_vec_rank"], both["_fts_rank"])
	}
	wantScore := 1.0/62.0 + 1.0/61.0
	if score, ok := both["_rrf_score"].(float64); !ok || math.Abs(score-wantScore) > 1e-15 {
		t.Errorf("combined RRF score = %v, want %.17g", both["_rrf_score"], wantScore)
	}
	if _, ok := got.Rows[1]["_fts_rank"]; ok {
		t.Errorf("vector-only row unexpectedly has _fts_rank: %#v", got.Rows[1])
	}
	if _, ok := got.Rows[2]["_vec_rank"]; ok {
		t.Errorf("FTS-only row unexpectedly has _vec_rank: %#v", got.Rows[2])
	}
}

func TestRAGFuseCandidatesSmallWindowMatchesIndexedPath(t *testing.T) {
	table := benchmarkRAGFuseTable(96)
	vecRows := make([]vecScoredRow, 24)
	ftsRows := make([]ftsScored, 24)
	for i := range vecRows {
		vecRows[i] = vecScoredRow{rowIdx: i, distance: float64(i) / 100}
		ftsRows[i] = ftsScored{rowIdx: 12 + i, score: float64(100 - i)}
	}
	got := ragFuseCandidates(table, vecRows, ftsRows, "cosine", 60, 6)

	// Invalid candidates are skipped after their rank is assigned. Appending
	// them forces indexed fusion without changing any valid rank or output row.
	wideFTS := append([]ftsScored(nil), ftsRows...)
	for i := 0; i < ragFusionLinearCandidateLimit; i++ {
		wideFTS = append(wideFTS, ftsScored{rowIdx: -1})
	}
	want := ragFuseCandidates(table, vecRows, wideFTS, "cosine", 60, 6)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("small fusion = %#v, indexed fusion = %#v", got, want)
	}
}

func TestRAGFuseSparseTextMatchesIndexedPath(t *testing.T) {
	table := benchmarkRAGFuseTable(100)
	vec := make([]vecScoredRow, 80)
	for i := range vec {
		vec[i] = vecScoredRow{rowIdx: i, distance: float64(i)}
	}
	vec[79].rowIdx = 1 // The last occurrence receives the text score.
	for _, text := range [][]ftsScored{nil, {{rowIdx: 1, score: 2}}, {{rowIdx: 99, score: 2}}} {
		// Invalid trailing IDs force indexed fusion without adding output rows.
		padded := append(append([]ftsScored(nil), text...), ftsScored{rowIdx: -1}, ftsScored{rowIdx: -1})
		got := ragFuseNativeCandidates(table, vec, text, 60, 100)
		want := ragFuseNativeCandidates(table, vec, padded, 60, 100)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("ranks or scores differ for text candidates %v", text)
		}
	}
}

func TestRAGFusionDenseMatchesSparseIndex(t *testing.T) {
	dense := &storage.Table{Rows: make([][]any, 128)}
	sparse := &storage.Table{Rows: make([][]any, 16384)}
	vec := make([]vecScoredRow, 80)
	fts := make([]ftsScored, 80)
	for i := range vec {
		vec[i] = vecScoredRow{rowIdx: i%67 - 1, distance: float64(i)}
		fts[i] = ftsScored{rowIdx: 33 + i%67, score: float64(i)}
	}
	for _, k := range []int{1, 24, 160} {
		want := fullSortRAGFusion(len(dense.Rows), vec, fts, 60)
		want = want[:min(k, len(want))]
		for _, table := range []*storage.Table{dense, sparse} {
			got := ragFuseNativeCandidates(table, vec, fts, 60, k)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("table rows=%d k=%d: fusion differs from full sort", len(table.Rows), k)
			}
		}
	}
}

func TestRAGFusionRankWidthBoundary(t *testing.T) {
	const count = math.MaxUint16 + 1
	table := &storage.Table{Rows: make([][]any, count+1)}
	vec := make([]vecScoredRow, count)
	for i := range vec {
		vec[i] = vecScoredRow{rowIdx: i, distance: float64(i)}
	}
	vec[0].rowIdx = -1
	for _, vectors := range []int{count - 3, count - 2, count} {
		// Late vector rows must keep their original rank and carry the text
		// score even when the candidate count crosses the compact range.
		fts := []ftsScored{{rowIdx: vectors - 1, score: 2}, {rowIdx: count, score: 1}}
		got := ragFuseNativeCandidates(table, vec[:vectors], fts, 60, 6)
		want := fullSortRAGFusion(len(table.Rows), vec[:vectors], fts, 60)[:6]
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("vectors=%d: fusion differs from full sort", vectors)
		}
	}
}

func TestRAGFusionPrunesOnlyWorseRanks(t *testing.T) {
	const window = 1024
	table := &storage.Table{Rows: make([][]any, window*2)}
	vec := make([]vecScoredRow, window)
	fts := make([]ftsScored, window)
	for i := range vec {
		vec[i] = vecScoredRow{rowIdx: i, distance: float64(i)}
		fts[i] = ftsScored{rowIdx: window/2 + i, score: float64(window - i)}
	}
	// Give a late vector hit a leading text rank and make text-only ranks
	// nonmonotone in encounter order by repeating the first text-only hit.
	fts[0].rowIdx = window - 1
	fts[len(fts)-1].rowIdx = window
	vec[10].rowIdx = -1
	for _, rrfK := range []float64{0, 60, 1e17, math.Inf(1)} {
		want := fullSortRAGFusion(len(table.Rows), vec, fts, rrfK)
		for _, k := range []int{1, 6, 24, 768} {
			got := ragFuseNativeCandidates(table, vec, fts, rrfK, k)
			if !reflect.DeepEqual(got, want[:k]) {
				t.Fatalf("rrf_k=%v k=%d: fusion differs from full sort", rrfK, k)
			}
		}
	}
}

func TestRAGFuseVectorOnlyWindowMatchesGeneralPath(t *testing.T) {
	table := benchmarkRAGFuseTable(100)
	vec := []vecScoredRow{
		{rowIdx: -1}, {rowIdx: 1, distance: 0.1}, {rowIdx: 100},
		{rowIdx: 1, distance: 0.2}, {rowIdx: 2, distance: 0.4},
	}
	// This invalid text hit leaves scores unchanged but exercises the
	// general path. Vector duplicates and skipped ranks remain visible.
	text := []ftsScored{{rowIdx: -1}}
	for _, rrfK := range []float64{-3, 0, 60, math.Inf(1)} {
		for _, k := range []int{0, 1, 2, 5} {
			got := ragFuseNativeCandidates(table, vec, nil, rrfK, k)
			want := ragFuseNativeCandidates(table, vec, text, rrfK, k)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("rrf_k=%v k=%d: vector-only window differs from general fusion", rrfK, k)
			}
		}
	}
}

// TestRAGContextHitSourceMatchesMaterializedHits keeps the compact
// context-expansion input behaviorally identical to the prior path, which
// first formatted full vector/RRF result rows and then used them only to read
// doc_id, chunk_index, and rank.
func TestRAGContextHitSourceMatchesMaterializedHits(t *testing.T) {
	table := &storage.Table{
		Cols: []storage.Column{
			{Name: "DOC_ID", Type: storage.TextType},
			{Name: "CHUNK_INDEX", Type: storage.IntType},
			{Name: "chunk_text", Type: storage.TextType},
			{Name: "embedding", Type: storage.VectorType},
		},
		Rows: [][]any{
			{"a", 0, "opening", []float64{0, 1}},
			{"a", 1, "middle", []float64{0.7, 0.3}},
			{"a", 2, "answer", []float64{1, 0}},
			{"b", 0, "other", []float64{0, 1}},
		},
	}
	source := ragSourceFromTable("default", table)
	vecRows := []vecScoredRow{{rowIdx: 2, distance: 0.1}, {rowIdx: 1, distance: 0.2}, {rowIdx: -1, distance: 0.3}}
	ftsRows := []ftsScored{{rowIdx: 1, score: 4}, {rowIdx: 3, score: 3}}

	t.Run("vector", func(t *testing.T) {
		materialized := materializeVecCandidates(table, vecRows, "cosine")
		legacy := ragSource{cols: materialized.Cols, rows: materialized.Rows}
		compact := ragContextHitSource(table, ragRowIndexesFromVec(vecRows), "DOC_ID", "CHUNK_INDEX")
		want := ragExpandContextFrom(source, legacy, "DOC_ID", "CHUNK_INDEX", "DOC_ID", "CHUNK_INDEX", 1, 0)
		got := ragExpandContextFrom(source, compact, "DOC_ID", "CHUNK_INDEX", "DOC_ID", "CHUNK_INDEX", 1, 0)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("compact vector expansion = %#v, materialized expansion = %#v", got, want)
		}
	})

	t.Run("hybrid", func(t *testing.T) {
		materialized := ragFuseCandidates(table, vecRows, ftsRows, "cosine", 60, 3)
		legacy := ragSource{cols: materialized.Cols, rows: materialized.Rows}
		fused := ragFuseNativeCandidates(table, vecRows, ftsRows, 60, 3)
		compact := ragContextHitSource(table, ragRowIndexesFromFused(fused), "DOC_ID", "CHUNK_INDEX")
		want := ragExpandContextFrom(source, legacy, "DOC_ID", "CHUNK_INDEX", "DOC_ID", "CHUNK_INDEX", 1, 0)
		got := ragExpandContextFrom(source, compact, "DOC_ID", "CHUNK_INDEX", "DOC_ID", "CHUNK_INDEX", 1, 0)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("compact hybrid expansion = %#v, materialized expansion = %#v", got, want)
		}
	})
}

var ragFuseBenchmarkSink *ResultSet

// BenchmarkRAGFuseCandidates isolates reciprocal-rank fusion after the two
// retrieval branches have already produced their compact row-ID candidates.
// The small sub-benchmark is the normal RAG default (candidate_k=4*k); the
// larger one catches avoidable per-candidate allocations in high-recall
// deployments that deliberately retrieve wider candidate sets.
func BenchmarkRAGFuseCandidates(b *testing.B) {
	for _, tc := range []struct {
		name       string
		candidates int
		textHits   int
		k          int
		rowStride  int
	}{
		{name: "candidate_k_24_return_6", candidates: 24, textHits: 24, k: 6},
		{name: "candidate_k_256_return_24", candidates: 256, textHits: 256, k: 24},
		{name: "candidate_k_256_no_text", candidates: 256, textHits: 0, k: 24},
		{name: "candidate_k_256_one_text", candidates: 256, textHits: 1, k: 24},
		{name: "candidate_k_256_sparse_table", candidates: 256, textHits: 256, k: 24, rowStride: 128},
		{name: "candidate_k_4096_return_24", candidates: 4096, textHits: 4096, k: 24},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stride := max(1, tc.rowStride)
			table := benchmarkRAGFuseTable(tc.candidates * 2 * stride)
			vecRows := make([]vecScoredRow, tc.candidates)
			ftsRows := make([]ftsScored, tc.textHits)
			for i := range vecRows {
				vecRows[i] = vecScoredRow{rowIdx: i * stride, distance: float64(i) / float64(tc.candidates)}
			}
			for i := range ftsRows {
				// Start halfway into the vector list so a full text window has 50% overlap.
				ftsRows[i] = ftsScored{rowIdx: (tc.candidates/2 + i) * stride, score: float64(tc.candidates - i)}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ragFuseBenchmarkSink = ragFuseCandidates(table, vecRows, ftsRows, "cosine", 60, tc.k)
			}
		})
	}
}

func benchmarkRAGFuseTable(rows int) *storage.Table {
	table := &storage.Table{
		Cols: []storage.Column{
			{Name: "chunk_id", Type: storage.TextType},
			{Name: "doc_id", Type: storage.TextType},
			{Name: "chunk_text", Type: storage.TextType},
			{Name: "quality", Type: storage.FloatType},
		},
		Rows: make([][]any, rows),
	}
	for i := range table.Rows {
		table.Rows[i] = []any{"chunk", "doc", "text", float64(i)}
	}
	return table
}

func TestRAGFusionMatchesFullSort(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for _, vectors := range []int{0, 1, 8, 100, 4096} {
		rows := max(8, vectors)
		table := benchmarkRAGFuseTable(rows)
		vec := make([]vecScoredRow, vectors)
		for i := range vec {
			// Include duplicate IDs and invalid IDs to test rank gaps.
			vec[i] = vecScoredRow{rowIdx: rng.Intn(rows+2) - 1, distance: rng.Float64()}
		}
		for _, text := range []int{0, 1, max(8, vectors)} {
			fts := make([]ftsScored, text)
			for i := range fts {
				fts[i] = ftsScored{rowIdx: rng.Intn(rows+2) - 1, score: rng.Float64()}
			}
			for _, rrfK := range []float64{-3, 60, math.Inf(1)} {
				expected := fullSortRAGFusion(rows, vec, fts, rrfK)
				for _, k := range []int{0, 1, 3, 24, vectors + text + 1} {
					got := ragFuseNativeCandidates(table, vec, fts, rrfK, k)
					want := expected[:min(k, len(expected))]
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("vectors=%d text=%d rrf_k=%v k=%d: fusion differs from full sort", vectors, text, rrfK, k)
					}
				}
			}
		}
	}
}

func fullSortRAGFusion(rows int, vec []vecScoredRow, fts []ftsScored, rrfK float64) []ragNativeCandidate {
	records := make([]ragNativeCandidate, 0, len(vec)+len(fts))
	byRow := make(map[int]int)
	for rank, hit := range vec {
		if hit.rowIdx >= 0 && hit.rowIdx < rows {
			byRow[hit.rowIdx] = len(records)
			records = append(records, ragNativeCandidate{rowIdx: hit.rowIdx, vecRank: rank + 1, distance: hit.distance})
		}
	}
	for rank, hit := range fts {
		if hit.rowIdx < 0 || hit.rowIdx >= rows {
			continue
		}
		i, exists := byRow[hit.rowIdx]
		if !exists {
			i = len(records)
			byRow[hit.rowIdx] = i
			records = append(records, ragNativeCandidate{rowIdx: hit.rowIdx})
		}
		records[i].ftsRank = rank + 1
		records[i].ftsScore = hit.score
	}
	for i := range records {
		if records[i].vecRank > 0 {
			records[i].rrfScore += 1 / (rrfK + float64(records[i].vecRank))
		}
		if records[i].ftsRank > 0 {
			records[i].rrfScore += 1 / (rrfK + float64(records[i].ftsRank))
		}
	}
	sort.SliceStable(records, func(i, j int) bool { return records[i].rrfScore > records[j].rrfScore })
	return records
}
