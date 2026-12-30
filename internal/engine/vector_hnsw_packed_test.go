package engine

import (
	"encoding/binary"
	"reflect"
	"testing"
)

func TestHNSWPackedBuildTopology(t *testing.T) {
	// Compare every edge, including reverse pruning. Comparing only the
	// search results could hide a graph built with aliased scratch vectors.
	for _, dims := range []int{33, 64} {
		table, queries := packedANNCorpus(256, dims, 1)
		table.Rows[2][1] = make([]byte, dims*4)
		table.Rows[5][1] = make([]byte, dims*4+1)
		table.Rows[7][1] = nil
		table.Rows[8][1] = queries[0]
		binary.LittleEndian.PutUint32(table.Rows[9][1].([]byte), 0x7fc00000)
		direct := directVecColumn(table, 1, len(table.Rows))
		packed := buildVecColumnCache(table, 1, true)
		for _, metric := range []string{"cosine", "dot", "l2", "manhattan"} {
			build := func(c vecSearchColumnCacheEntry) *vecHNSWIndex {
				t.Helper()
				idx, err := buildVecHNSWIndex(t.Context(), table, metric, dims, c)
				if err != nil {
					t.Fatal(err)
				}
				return idx
			}
			got, want := build(direct), build(packed)
			if got.entry != want.entry || got.maxLevel != want.maxLevel || !reflect.DeepEqual(got.levels, want.levels) || !reflect.DeepEqual(got.neighbors, want.neighbors) {
				t.Fatalf("%s, dims=%d: packed build changed the graph", metric, dims)
			}
			if direct.direct.build != nil {
				t.Fatal("builder scratch escaped to the query column")
			}
		}
	}
}

func TestHNSWPackedBuildRowReuse(t *testing.T) {
	const dims = 64
	table, _ := packedANNCorpus(128, dims, 0)
	direct := directVecColumn(table, 1, len(table.Rows))
	build := direct.forGraphBuild("cosine")
	rows := newVecRowResolver(&build, true)
	allocs := testing.AllocsPerRun(3, func() {
		for row := range table.Rows {
			if !build.loadGraphRow(&direct, row, dims) {
				t.Fatal("valid row rejected")
			}
			query, norm, ok := rows.graphRow(row, vecHNSWM0)
			if !ok || norm == 0 || len(query) != dims {
				t.Fatal("missing insertion query")
			}
			if _, otherNorm, ok := rows.graphRow(row, 0); !ok || otherNorm != norm {
				t.Fatal("invalid cached norm")
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("loading packed rows after scratch warmup allocated %.0f times", allocs)
	}
}

func TestHNSWPackedNeighborOrder(t *testing.T) {
	const dims = 64
	table, queries := packedANNCorpus(128, dims, 1)
	table.Rows[11][1] = make([]byte, dims*4)
	binary.LittleEndian.PutUint32(table.Rows[9][1].([]byte), 0x7f800000)
	cache := directVecColumn(table, 1, len(table.Rows))
	query := queries[0]
	scorer := newVecRowScorer("cosine", query, vectorL2Norm(query), newVecRowResolver(&cache, true))
	links := []int{9, 64, 11, 64, 63, 5, 65, 127, 8, 1, 0, 7}
	for _, mixed := range []bool{false, true} {
		if mixed {
			table.Rows[5][1] = query
			table.Rows[8][1] = nil
		}
		for _, bitmap := range []bool{false, true} {
			var visited vecVisitedSet
			if bitmap {
				visited.ensureBitmap(len(table.Rows))
			} else {
				visited.ensure(len(table.Rows))
			}
			visited.reset()
			visited.visit(65)
			var batch hnswPackedNeighbors
			var got, want []vecScoredRow
			for i, row := range batch.score(&scorer, links, &visited) {
				got = append(got, vecScoredRow{rowIdx: row, distance: batch.distances[i]})
			}
			for _, row := range []int{64, 63, 5, 127, 8, 1, 0, 7} {
				if d, ok := scorer.distance(row); ok {
					want = append(want, vecScoredRow{rowIdx: row, distance: d})
				}
			}
			assertVecResultBits(t, got, want)
			if len(batch.score(&scorer, links, &visited)) != 0 {
				t.Fatal("processed an already visited neighbor")
			}
		}
	}
}

func TestHNSWPackedFilteredBuild(t *testing.T) {
	const dims = 64
	table, _ := packedANNCorpus(256, dims, 0)
	table.Rows[12][1] = nil
	direct := directVecColumn(table, 1, len(table.Rows))
	packed := buildVecColumnCache(table, 1, true)
	for _, step := range []int{2, ragFilteredANNCompactDivisor} {
		filter := &ragRowFilter{}
		for i := 0; i < len(table.Rows); i += step {
			filter.rows = append(filter.rows, i)
		}
		build := func(c vecSearchColumnCacheEntry) *vecHNSWIndex {
			t.Helper()
			idx, err := buildRAGFilteredANNIndex(t.Context(), table, "cosine", dims, c, filter)
			if err != nil {
				t.Fatal(err)
			}
			return idx
		}
		got, want := build(direct), build(packed)
		if !reflect.DeepEqual(got.filteredRows, want.filteredRows) || !reflect.DeepEqual(got.neighbors, want.neighbors) {
			t.Fatalf("step %d: filtered graph changed", step)
		}
		if local := got.filteredCache; local != nil && local.direct.build != nil {
			t.Fatal("filter-local cache retained builder scratch")
		}
	}
}

func TestHNSWSharedTopologyDetachesBeforeMutation(t *testing.T) {
	const dims = 16
	const tenant = "shared-topology"
	isolateHNSWCacheBudget(t, vecHNSWCacheDefaultBytes)
	table, _ := packedANNCorpus(256, dims, 0)
	// Use a sparse column to exercise sharing without a large build in CI.
	for len(table.Rows) < vecHNSWShareMinRows {
		table.Rows = append(table.Rows, []any{len(table.Rows), nil})
	}
	defer purgeVectorCachesFor(tenant, table.Name)
	cache := directVecColumn(table, 1, len(table.Rows))
	fresh, err := getVecHNSWIndex(t.Context(), tenant, table, 1, "cosine", dims, cache)
	if err != nil {
		t.Fatal(err)
	}
	stored := table.VectorIndexes[vecPersistentHNSWKey(1, "cosine")]
	before, charge := clonePersistentVecIndex(stored)
	loaded := loadPersistentVecHNSWIndex(table, 1, "cosine", dims, cache)
	for _, idx := range []*vecHNSWIndex{fresh, loaded} {
		if idx == nil || idx.sharedRows != len(stored.Levels) || !idx.packedTopology || idx.topologyBytes != charge ||
			&idx.levels[0] != &stored.Levels[0] || &idx.neighbors[0] != &stored.Neighbors[0] {
			t.Fatal("expected a shared, fully charged snapshot")
		}
	}
	// A private copy is the reference for incremental inserts and removals.
	ref := loadPersistentVecHNSWIndex(table, 1, "cosine", dims, cache)
	ref.mu.Lock()
	ref.ownTopology()
	ref.mu.Unlock()
	key := vecIndexCacheKey{source: table, tenant: tenant, table: table.Name, colIdx: 1, metric: "cosine"}
	if fresh.cacheBytes != vecHNSWIndexBytes(key, fresh) || vecHNSWCacheBytes != fresh.cacheBytes {
		t.Fatal("shared storage was not charged to the runtime cache")
	}
	// No headroom for the private graph's new row and reverse links.
	vecHNSWCacheMu.Lock()
	vecHNSWCacheMaxBytes = fresh.cacheBytes
	vecHNSWCacheMu.Unlock()

	table.Rows = append(table.Rows, []any{len(table.Rows), table.Rows[0][1]})
	table.Version++
	cache = directVecColumn(table, 1, len(table.Rows))
	grown, err := getVecHNSWIndex(t.Context(), tenant, table, 1, "cosine", dims, cache)
	if err != nil || grown != fresh || grown.sharedRows != len(stored.Levels) || len(grown.privateNodes) == 0 || len(grown.levels) != len(table.Rows) {
		t.Fatalf("failed to detach on append: %v", err)
	}
	// The outer slices changed, but most existing nodes should still
	// share their adjacency lists, even after pruning full lists.
	var shared, private int
	for row, layers := range stored.Neighbors {
		if len(layers) == 0 {
			continue
		}
		if &grown.neighbors[row][0] == &layers[0] {
			shared++
		} else {
			private++
		}
	}
	if private == 0 || shared <= private || &grown.levels[0] == &stored.Levels[0] {
		t.Fatalf("append detached %d nodes and left %d shared", private, shared)
	}
	if vecHNSWCache[key] != nil || vecHNSWCacheBytes != 0 {
		t.Fatal("over-budget graph remained cached after detaching")
	}
	extend := func(idx *vecHNSWIndex) {
		t.Helper()
		idx.mu.Lock()
		defer idx.mu.Unlock()
		if err := extendVecHNSWIndex(t.Context(), idx, cache); err != nil {
			t.Fatal(err)
		}
	}
	extend(ref)
	for i := 1; i <= 48; i++ {
		table.Rows = append(table.Rows, []any{len(table.Rows), table.Rows[i][1]})
	}
	cache = directVecColumn(table, 1, len(table.Rows))
	extend(grown)
	extend(ref)
	checkTopology := func() {
		t.Helper()
		if !reflect.DeepEqual(grown.neighbors, ref.neighbors) || !reflect.DeepEqual(grown.levels, ref.levels) ||
			grown.entry != ref.entry || grown.maxLevel != ref.maxLevel {
			t.Fatal("incremental graph differs from a private copy")
		}
	}
	checkTopology()
	if !reflect.DeepEqual(stored, before) {
		t.Fatal("appending changed the published snapshot")
	}

	table.Rows = table.Rows[1:]
	cache = directVecColumn(table, 1, len(table.Rows))
	for _, idx := range []*vecHNSWIndex{grown, ref} {
		idx.mu.Lock()
		removed, ok := vecHNSWApplyRemovals(idx, cache, []int{0})
		idx.mu.Unlock()
		if !ok || removed != 1 || idx.sharedRows != 0 || idx.privateNodes != nil || len(idx.levels) != len(table.Rows) {
			t.Fatal("failed to detach on removal")
		}
	}
	checkTopology()
	if !reflect.DeepEqual(stored, before) {
		t.Fatal("removing a node changed the published snapshot")
	}
}

func BenchmarkHNSWPackedBuild(b *testing.B) {
	const dims = 64
	table, _ := packedANNCorpus(4096, dims, 0)
	direct := directVecColumn(table, 1, len(table.Rows))
	b.ReportAllocs()
	for b.Loop() {
		idx, err := buildVecHNSWIndex(b.Context(), table, "cosine", dims, direct)
		if err != nil || idx.entry < 0 {
			b.Fatalf("no search entry after construction: %v", err)
		}
	}
}
