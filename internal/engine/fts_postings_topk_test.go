package engine

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestFTSPostingTopKMatchesDocumentScan(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	table := storage.NewTable("posting_topk", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	for row := 0; row < 400; row++ {
		terms := make([]string, rng.Intn(100)+1)
		for i := range terms {
			terms[i] = fmt.Sprintf("term%d", rng.Intn(30))
		}
		table.Rows = append(table.Rows, []any{strings.Join(terms, " ")})
	}
	table.Rows = append(table.Rows, []any{nil}, []any{""})
	table.Version++
	cache := getFTSDocCache("default", table, []int{0})
	idf := ftsIDFLookup(cache)
	var allowed []int32
	for row := 0; row < len(cache.docs); row += 5 {
		allowed = append(allowed, int32(row))
	}
	for trial := 0; trial < 70; trial++ {
		termCount := 2 + rng.Intn(10)
		if trial%3 == 0 {
			termCount = 1
		}
		terms := make([]string, termCount)
		for i := range terms {
			terms[i] = fmt.Sprintf("term%d", rng.Intn(40))
		}
		if trial == 0 {
			terms = []string{"absent", "missing"}
		}
		bound := ftsBindIDF(ftsParseQuery(strings.Join(terms, " OR ")), idf, cache.termIDs)
		for _, k := range []int{1, 3, 24, math.MaxInt} {
			got, err := ftsScanTopK(t.Context(), cache, bound, idf, nil, false, k)
			if err != nil {
				t.Fatal(err)
			}
			heap, err := ftsScanRange(t.Context(), cache, bound, idf, nil, false, 0, len(cache.docs), k)
			if err != nil {
				t.Fatal(err)
			}
			want := ftsTopKFromHeap(&heap, k)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("trial=%d k=%d got=%v want=%v", trial, k, got, want)
			}
			got, err = ftsDisjunctionTopK(t.Context(), cache, bound, k, allowed)
			if err != nil {
				t.Fatal(err)
			}
			heap, err = ftsScanRange(t.Context(), cache, bound, idf, allowed, true, 0, len(allowed), k)
			if err != nil {
				t.Fatal(err)
			}
			want = ftsTopKFromHeap(&heap, k)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("trial=%d k=%d: authorized postings differ from document scan", trial, k)
			}
			// A restricted candidate set must never be widened by the posting path.
			rows := []int32{1, 4, 9}
			got, err = ftsScanTopK(t.Context(), cache, bound, idf, rows, true, k)
			if err != nil {
				t.Fatal(err)
			}
			for _, hit := range got {
				if hit.rowIdx != 1 && hit.rowIdx != 4 && hit.rowIdx != 9 {
					t.Fatal("restricted row escaped")
				}
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, query := range []string{"term1", "term1 OR term2", "absent"} {
		bound := ftsBindIDF(ftsParseQuery(query), idf, cache.termIDs)
		if _, err := ftsScanTopK(ctx, cache, bound, idf, nil, false, 3); err == nil {
			t.Fatalf("%q ignored cancellation", query)
		}
	}
}

func TestFTSDisjunctionMergeKeepsTiesAndOverlappingRows(t *testing.T) {
	table := storage.NewTable("posting_topk_ties", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	for _, body := range []string{"alpha", "beta", "alpha", "beta", "alpha beta", "alpha beta"} {
		table.Rows = append(table.Rows, []any{body})
	}
	t.Cleanup(func() { purgeFTSCachesFor("default", table.Name) })
	cache := getFTSDocCache("default", table, []int{0})
	node := ftsBindIDF(ftsParseQuery("beta OR alpha OR alpha"), ftsIDFLookup(cache), cache.termIDs)
	for _, tt := range []struct {
		allowed []int32
		want    []int
	}{
		{nil, []int{0, 1, 2, 3, 4, 5}},
		{[]int32{1, 2, 4, 5}, []int{1, 2, 4, 5}},
		{[]int32{}, nil},
	} {
		for _, k := range []int{1, 2, 4, 6} {
			got, err := ftsDisjunctionTopK(t.Context(), cache, node, k, tt.allowed)
			want := tt.want[:min(k, len(tt.want))]
			if err != nil || len(got) != len(want) {
				t.Fatalf("authorized=%v k=%d: got %v, want %v (%v)", tt.allowed, k, got, want, err)
			}
			for i, row := range want {
				if got[i].rowIdx != row {
					t.Fatalf("authorized=%v k=%d: got %v, want rows %v", tt.allowed, k, got, want)
				}
			}
		}
	}
}

func TestFTSIndexedDisjunctionMatchesDocumentScan(t *testing.T) {
	const tenant, name = "default", "indexed_posting_topk"
	table := storage.NewTable(name, []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	for i := range 3072 {
		var body strings.Builder
		body.WriteString(strings.Repeat("alpha ", i%8))
		body.WriteString(strings.Repeat("beta ", i%11))
		body.WriteString(strings.Repeat("gamma ", i%19))
		if i%13 == 0 {
			body.WriteString("rare")
		}
		table.Rows = append(table.Rows, []any{body.String()})
	}
	t.Cleanup(func() { purgeFTSCachesFor(tenant, name) })
	cache := getFTSDocCache(tenant, table, []int{0})
	idf := ftsIDFLookup(cache)
	allowed := make([]int32, 0, len(cache.docs)/2)
	for row := 0; row < len(cache.docs); row += 2 {
		allowed = append(allowed, int32(row))
	}
	for _, query := range []string{"rare OR beta OR alpha OR gamma", "alpha OR beta OR alpha", "alpha OR absent", "rare OR absent"} {
		node := ftsBindIDF(ftsParseQuery(query), idf, cache.termIDs)
		for _, k := range []int{511, 512, 1024, math.MaxInt} {
			for _, rows := range [][]int32{nil, allowed} {
				got, err := ftsDisjunctionTopK(t.Context(), cache, node, k, rows)
				if err != nil {
					t.Fatal(err)
				}
				count := len(cache.docs)
				if rows != nil {
					count = len(rows)
				}
				reference, err := ftsScanRange(t.Context(), cache, node, idf, rows, rows != nil, 0, count, k)
				if err != nil {
					t.Fatal(err)
				}
				if want := ftsTopKFromHeap(&reference, k); !reflect.DeepEqual(got, want) {
					t.Fatalf("%q k=%d authorized=%t: indexed ranking differs from the document scan", query, k, rows != nil)
				}
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	node := ftsBindIDF(ftsParseQuery("alpha OR beta"), idf, cache.termIDs)
	if _, err := ftsDisjunctionTopK(ctx, cache, node, 512, nil); err != context.Canceled {
		t.Fatalf("indexed scan cancellation: got %v", err)
	}
}
