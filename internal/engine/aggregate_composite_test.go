package engine

import (
	"fmt"
	"math"
	"math/big"
	"reflect"
	"testing"
)

func TestAggregateStateBlockKeepsGroupsSeparate(t *testing.T) {
	projs := []simpleAggregateProjection{
		{kind: aggGroupCol},
		{kind: aggCount},
		{kind: aggSum},
		{kind: aggMin},
		{kind: aggAvg},
		{kind: aggMax},
		{kind: aggGroupCol},
	}
	groups := newAggregateGroups(projs, 1)
	var states []*simpleAggregateState
	for i := range 12 {
		state := groups.state([]any{i}, []int{0})
		*state.countAt(1) = i + 1
		*state.countAt(4) = i + 2
		state.addSum(2, 2*i+1, len(projs))
		state.addSum(4, 3*i+1, len(projs))
		state.addMinMax(3, aggMin, i+10)
		state.addMinMax(5, aggMax, i+20)
		states = append(states, state)
	}
	if count := len(states[0].countValues()); count != 4 {
		t.Fatalf("count span width = %d, want four slots from COUNT through AVG", count)
	}
	keys := states[0].groupValues()
	if extrema := cap(keys) - len(keys); extrema != 3 {
		t.Fatalf("MIN/MAX span width = %d, want three slots from MIN through MAX", extrema)
	}
	states[1].reset()
	states[1].groupValues()[0] = 100
	if *states[1].countAt(1) != 0 || *states[1].countAt(2) != 0 || *states[1].countAt(4) != 0 ||
		*states[1].minMaxAt(3) != nil || *states[1].minMaxAt(5) != nil ||
		states[1].sumAt(2).sum() != 0 || states[1].sumAt(4).sum() != 0 {
		t.Fatal("reset left part of the old group state")
	}
	for i, state := range states {
		if i == 1 {
			continue
		}
		if state.groupValues()[0] != i || *state.countAt(1) != i+1 || *state.countAt(2) != 1 || *state.countAt(4) != i+3 ||
			state.sumAt(2).sum() != 2*i+1 || state.sumAt(4).sum() != 3*i+1 ||
			*state.minMaxAt(3) != i+10 || *state.minMaxAt(5) != i+20 {
			t.Errorf("group %d was overwritten", i)
		}
	}
}

func BenchmarkAggregateCompositeLookup(b *testing.B) {
	for _, cardinality := range []int{350, 20000} {
		b.Run(fmt.Sprint(cardinality), func(b *testing.B) {
			rows := make([][]any, 20000)
			for i := range rows {
				group := i % cardinality
				rows[i] = []any{fmt.Sprintf("group-%d", group%50), fmt.Sprintf("sub-%d", group/50)}
			}
			projs := []simpleAggregateProjection{{kind: aggCount}}
			cols := []int{0, 1}
			b.ReportAllocs()
			for b.Loop() {
				groups := newAggregateGroups(projs, len(cols))
				for _, row := range rows {
					*groups.state(row, cols).countAt(0)++
				}
				if len(groups.order) != cardinality {
					b.Fatalf("got %d groups, want %d", len(groups.order), cardinality)
				}
			}
		})
	}
}

func BenchmarkGroupByTextAndInteger(b *testing.B) {
	db := setupPerfTable(b, 20000)
	b.Cleanup(func() { _ = db.Close() })
	table, err := db.Get("default", "t")
	if err != nil {
		b.Fatal(err)
	}
	for i, row := range table.Rows {
		row[0] = i / 50 % 7
	}
	runBench(b, db, `SELECT grp, id, COUNT(*) AS n, AVG(val) AS a FROM t GROUP BY grp, id`)
}

func TestCompositeGroupLookupMatchesEncodedKeys(t *testing.T) {
	values := []any{
		"", "a", "b", "a\x1fb", "b\x1fc", "a;b", "S1:a;", "N;", "1",
		1, int64(1), float64(1), nil, true, false,
		float64(0), math.Copysign(0, -1), math.NaN(),
		math.Float64frombits(0x7ff8000000000001), math.Inf(1),
		[]byte("a"), big.NewRat(1, 3),
	}
	projs := []simpleAggregateProjection{{kind: aggCount}}
	for _, cols := range [][]int{{0, 1}, {1, 0}, {2, 0}, {0, 0}} {
		t.Run(fmt.Sprint(cols), func(t *testing.T) {
			got := newAggregateGroups(projs, len(cols))
			want := newAggregateGroups(projs, len(cols))
			for range 3 {
				for _, left := range values {
					for _, right := range values {
						raw := []any{left, right, "constant"}
						*got.state(raw, cols).countAt(0)++
						*want.encodedState(raw, cols).countAt(0)++
					}
				}
			}
			if len(got.order) != len(want.order) {
				t.Fatalf("got %d groups, want %d", len(got.order), len(want.order))
			}
			encode := func(values []any) string {
				var key []byte
				for _, v := range values {
					key = writeFmtKeyPart(key, v)
				}
				return string(key)
			}
			for i, state := range got.order {
				if encode(state.groupValues()) != encode(want.order[i].groupValues()) || !reflect.DeepEqual(state.countValues(), want.order[i].countValues()) {
					t.Fatalf("group %d: changed equivalence, encounter order or aggregate values", i)
				}
			}
		})
	}
}
