package engine

import (
	"context"
	"reflect"
	"slices"
	"testing"
)

func TestIVFLabelGroups(t *testing.T) {
	const rows = 257
	labels := newIVFLabels(rows)
	var probes [ivfMaxCells]uint8
	for i := range probes {
		if i%3 == 0 {
			probes[i] = 1
		}
	}
	// Rewrite full groups across uneven worker boundaries, including
	// the partially occupied final group.
	for _, shift := range []int{63, 0} {
		err := assignIVFCentroidsParallel(t.Context(), 3, rows, func(i int, _ *[]float64) {
			labels.set(i, (i+shift)%ivfMaxCells)
		})
		if err != nil {
			t.Fatal(err)
		}
		for i := range rows {
			if got, want := int(labels.at(i)), (i+shift)%ivfMaxCells; got != want {
				t.Fatalf("row %d: cell=%d want %d", i, got, want)
			}
		}
	}
	for start := range 4 {
		for tail := range 4 {
			end := rows - tail
			var want []int
			for i := start; i < end; i++ {
				if probes[i%ivfMaxCells] != 0 {
					want = append(want, i)
				}
			}
			got := make([]int, end-start)
			n := labels.selectRows(got, start, end, nil, &probes)
			if !slices.Equal(got[:n], want) {
				t.Fatalf("row selection changed for [%d,%d)", start, end)
			}
		}
	}
}

func TestIVFLabelGaps(t *testing.T) {
	const count, dims = ivfLargeRows + 3, 16
	table, queries := packedANNCorpus(count, dims, 1)
	for i := 0; i < count; i += 17 {
		table.Rows[i][1] = nil
	}
	table.Rows[63][1] = []byte{1, 2, 3}
	table.Rows[64][1] = make([]byte, (dims-1)*4)
	direct := directVecColumn(table, 1, count)
	cached := buildVecColumnCache(table, 1, true)
	for _, metric := range []string{"cosine", "l2"} {
		ref, err := legacyIVFBuild(t.Context(), table, metric, dims, cached)
		if err != nil {
			t.Fatal(err)
		}
		for _, cache := range []vecSearchColumnCacheEntry{direct, cached} {
			idx, err := buildVecIVFIndex(t.Context(), table, metric, dims, cache)
			if err != nil {
				t.Fatal(err)
			}
			if idx.lists != nil || len(idx.valid) != (count+63)/64 || len(idx.labels) != (count+3)/4 {
				t.Fatalf("unexpected layout for %s with gaps", metric)
			}
			key, empty := vecIndexCacheKey{}, *idx
			empty.valid = nil
			if delta := vecIVFIndexBytes(key, idx) - vecIVFIndexBytes(key, &empty); delta != uint64(8*len(idx.valid)) {
				t.Fatalf("validity cache charge = %d", delta)
			}
			if !reflect.DeepEqual(idx.centroids, ref.centroids) {
				t.Fatalf("%s centroids changed with gaps", metric)
			}
			for cell, list := range ref.lists {
				if idx.cellCounts[cell] != len(list) {
					t.Fatalf("%s count changed in cell %d", metric, cell)
				}
				for _, row := range list {
					if !ivfRowPresent(idx.valid, row) || int(idx.labels.at(row)) != cell {
						t.Fatalf("%s assignment changed for row %d", metric, row)
					}
				}
			}
			q, norm := queries[0], vectorL2Norm(queries[0])
			for _, k := range []int{1, 10, 300} {
				got, err := idx.search(t.Context(), q, norm, k, cache)
				if err != nil {
					t.Fatal(err)
				}
				want, err := ref.search(t.Context(), q, norm, k, cached)
				if err != nil {
					t.Fatal(err)
				}
				assertVecResultBits(t, got, want)
			}
		}
	}
}

func TestIVFLabelSearch(t *testing.T) {
	const dims = 8
	table, queries := packedANNCorpus(ivfLargeRows, dims, 2)
	direct := directVecColumn(table, 1, len(table.Rows))
	packed := buildVecColumnCache(table, 1, true)
	idx, err := buildVecIVFIndex(t.Context(), table, "cosine", dims, direct)
	if err != nil {
		t.Fatal(err)
	}
	if len(idx.labels) != (len(table.Rows)+3)/4 || idx.lists != nil {
		t.Fatalf("dense index has %d labels and %d lists", len(idx.labels), len(idx.lists))
	}
	ref := *idx
	ref.labels = nil
	key := vecIndexCacheKey{}
	if delta := vecIVFIndexBytes(key, idx) - vecIVFIndexBytes(key, &ref); delta != uint64(3*len(idx.labels)) {
		t.Fatalf("label cache charge = %d", delta)
	}
	ref.lists = make([][]int, len(idx.centroids))
	for row := range table.Rows {
		label := idx.labels.at(row)
		ref.lists[label] = append(ref.lists[label], row)
	}
	for _, cache := range []vecSearchColumnCacheEntry{direct, packed} {
		for _, query := range queries {
			norm := vectorL2Norm(query)
			for _, k := range []int{1, 10, 300} {
				got, err := idx.search(t.Context(), query, norm, k, cache)
				if err != nil {
					t.Fatal(err)
				}
				want, err := ref.search(t.Context(), query, norm, k, cache)
				if err != nil {
					t.Fatal(err)
				}
				assertVecResultBits(t, got, want)
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := idx.search(ctx, queries[0], vectorL2Norm(queries[0]), 10, direct); err != context.Canceled {
		t.Fatalf("canceled search returned %v", err)
	}
}

func TestIVFLabelPackedCosine(t *testing.T) {
	const dims, count = 64, 4103
	table, queries := packedANNCorpus(count, dims, 2)
	// Physical row zero ties for the best distance but sits outside the
	// first two probes. Within them the packed row must win the tie with
	// a native row, even when the latter is evaluated first.
	tied, ok := packedSearchVector(table.Rows[1][1].([]byte))
	if !ok {
		t.Fatal("invalid fixture")
	}
	table.Rows[0][1] = table.Rows[1][1]
	table.Rows[2][1] = tied
	table.Rows[5][1] = make([]byte, dims*4)
	table.Rows[6][1] = make([]byte, dims*4-1)
	table.Rows[9][1] = nil
	table.Rows[count-1][1] = table.Rows[1][1]

	centroids := [][]float64{tied, tied, tied, tied}
	idx := vecIVFIndex{
		metric: "cosine", dims: dims, centroids: centroids, centroidNorms: centroidNorms(centroids),
		labels: newIVFLabels(count), cellCounts: make([]int, len(centroids)),
	}
	ref := idx
	ref.labels, ref.lists = nil, make([][]int, len(centroids))
	for row := range count {
		cell := (row + 3) % len(centroids)
		if row >= 64 && row < 128 {
			cell = 3 // a whole batch outside the first probes
		}
		idx.labels.set(row, cell)
		idx.cellCounts[cell]++
		ref.lists[cell] = append(ref.lists[cell], row)
	}
	direct := directVecColumn(table, 1, count)
	cached := buildVecColumnCache(table, 1, true)
	for _, query := range append(queries, tied) {
		norm := vectorL2Norm(query)
		for _, k := range []int{1, 10, 64} {
			got, err := idx.search(t.Context(), query, norm, k, direct)
			if err != nil {
				t.Fatal(err)
			}
			want, err := ref.search(t.Context(), query, norm, k, cached)
			if err != nil || len(want) != k {
				t.Fatalf("reference returned %d results for k=%d: %v", len(want), k, err)
			}
			assertVecResultBits(t, got, want)
		}
	}
}

func TestIVFLabelProbeBudget(t *testing.T) {
	table, _ := packedANNCorpus(ivfLargeRows, 1, 1)
	idx := vecIVFIndex{
		metric:        "l2",
		centroids:     make([][]float64, 64),
		centroidNorms: make([]float64, 64),
		labels:        newIVFLabels(len(table.Rows)),
	}
	for i := range idx.centroids {
		idx.centroids[i] = []float64{float64(i)}
	}
	// Only two rows in the first half. The next cell adds tied rows,
	// and a closer row in the last cell must stay outside the frontier.
	for i, row := range table.Rows {
		idx.labels.set(i, 32)
		row[1] = []float64{2}
	}
	idx.labels.set(0, 63)
	table.Rows[0][1] = []float64{0}
	idx.labels.set(1, 0)
	idx.labels.set(2, 31)
	table.Rows[2][1] = []float64{1}
	idx.cellCounts = make([]int, len(idx.centroids))
	for row := range table.Rows {
		idx.cellCounts[idx.labels.at(row)]++
	}
	cache := buildVecColumnCache(table, 1, false)
	for k, want := range map[int][]int{1: {2}, 3: {2, 1, 3}} {
		got, err := idx.search(t.Context(), []float64{0}, 0, k, cache)
		if err != nil || len(got) != k {
			t.Fatalf("k=%d: %v, %v", k, got, err)
		}
		for i, row := range want {
			if got[i].rowIdx != row {
				t.Fatalf("k=%d: got %v, want rows %v", k, got, want)
			}
		}
	}

	// Force one unscorable candidate after the counts were recorded.
	table.Rows[1][1] = nil
	cache = buildVecColumnCache(table, 1, false)
	got, err := idx.search(t.Context(), []float64{0}, 0, 2, cache)
	if err != nil || len(got) != 2 || got[0].rowIdx != 2 || got[1].rowIdx != 3 {
		t.Fatalf("short page after probing: %v, %v", got, err)
	}
}
