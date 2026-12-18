//go:build !tinygo && !tinygo.wasm && !baremetal

package engine

import (
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestLinkedTextGroupPageMatchesCompleteResults(t *testing.T) {
	const groupCount, groupSize = 700, 4
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("text_groups", []storage.Column{
		{Name: "g", Type: storage.TextType}, {Name: "v", Type: storage.InterfaceType},
	}, false)
	keys := make([]any, groupCount)
	keys[1] = ""
	for i := 2; i < len(keys); i++ {
		keys[i] = fmt.Sprintf("g-%04d", i)
	}
	for i := range groupCount * groupSize {
		group, ordinal := i*373%groupCount, i/groupCount
		var value any = [groupSize]float64{1e16, -1e16, 1, 1}[ordinal]
		switch {
		case group%19 == 0:
			value = nil
		case group%11 == 0:
			value = [groupSize]int64{math.MaxInt64, 1, -1, 1}[ordinal]
		case group%7 == 0:
			value = big.NewRat(int64(group+ordinal), 3)
		}
		table.Rows = append(table.Rows, []any{keys[group], value})
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	const query = `SELECT g, COUNT(*) AS n, COUNT(v) AS present, SUM(v) AS total,
		AVG(v) AS mean, MIN(v) AS low, MAX(v) AS peak FROM text_groups GROUP BY g ORDER BY `
	for _, tc := range []struct {
		order    string
		offset   int
		deferred bool
	}{
		{"n DESC", 1, false},
		{"total DESC NULLS FIRST, g DESC NULLS LAST", 21, false},
		{"g NULLS FIRST, peak", 21, true},
		{"peak NULLS FIRST, peak, low DESC", 21, true},
	} {
		sql := query + tc.order
		pageSQL := fmt.Sprintf("%s LIMIT 20 OFFSET %d", sql, tc.offset)
		page, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(pageSQL))
		if err != nil || !profiledLinkedTextGroupPage(profile) || profiledDeferredTextGroupPage(profile) != tc.deferred {
			t.Fatalf("%s: expected linked page with deferred=%t, err = %v", tc.order, tc.deferred, err)
		}
		fallback := execSQL(t, db, strings.Replace(pageSQL, "GROUP BY", "WHERE 1=1 GROUP BY", 1))
		complete := execSQL(t, db, sql)
		if !reflect.DeepEqual(page, fallback) || !reflect.DeepEqual(page.Rows, complete.Rows[tc.offset:tc.offset+20]) {
			t.Fatalf("%s: linked page differs from hash aggregation or the full result", tc.order)
		}
	}

	for _, query := range []string{
		`SELECT g, COUNT(DISTINCT v) AS n FROM text_groups GROUP BY g ORDER BY n LIMIT 8`,
		query + "g LIMIT 8 OFFSET 500",
	} {
		_, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(query))
		if err != nil || profiledLinkedTextGroupPage(profile) {
			t.Fatalf("%s: expected fallback, err = %v", query, err)
		}
	}
	const expression = `SELECT g, SUM(1 / 0) AS n FROM text_groups GROUP BY g ORDER BY n LIMIT 8`
	_, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(expression))
	if err == nil || profiledLinkedTextGroupPage(profile) {
		t.Fatalf("aggregate expression: expected an error from fallback, err = %v", err)
	}

	// A non-text key outside the sample must still fall back.
	table.Rows[len(table.Rows)-1][0] = 123
	_, profile, err = ExecuteWithProfile(t.Context(), db, "default", mustParse(query+"g LIMIT 8"))
	if err != nil || profiledLinkedTextGroupPage(profile) {
		t.Fatalf("mixed key: expected fallback, err = %v", err)
	}
}

func TestLinkedTextGroupPageRejectsSmallDimensions(t *testing.T) {
	const groupCount, rowCount = 256, 9984
	keys := make([][]any, groupCount)
	for i := range keys {
		keys[i] = []any{fmt.Sprint(i)}
	}
	rows := make([][]any, rowCount)
	for i := range rows {
		rows[i] = keys[i%groupCount]
	}
	if enough, err := sampleTextGroups(t.Context(), rows, 0, len(rows)/8); enough || err != nil {
		t.Fatalf("sample on a %d-group dimension returned enough=%t, err=%v", groupCount, enough, err)
	}
}

func TestLinkedTextGroupPageRowPositionBoundary(t *testing.T) {
	rows := make([][]any, math.MaxUint16, math.MaxUint16+1)
	row := []any{"one group"}
	for i := range rows {
		rows[i] = row
	}
	firstRows, next, err := linkTextGroupRows(t.Context(), rows, 0, 1, 1)
	if err != nil || len(firstRows) != 1 || firstRows[0] != 1 ||
		next[math.MaxUint16-2] != math.MaxUint16 || next[math.MaxUint16-1] != 0 {
		t.Fatalf("last uint16 position did not form a link, first rows = %v, err = %v", firstRows, err)
	}
	plan := &simpleAggregatePlan{table: &storage.Table{Rows: rows[:math.MaxUint16+1]}}
	if _, used, err := executeTextGroupPage(ExecEnv{ctx: t.Context()}, plan, nil, 0); used || err != nil {
		t.Fatalf("wider input should fall back, used=%t, err=%v", used, err)
	}
}

func TestTextGroupSlotsResolveFingerprintCollisions(t *testing.T) {
	rows := [][]any{{"alpha"}, {"beta"}, {"alpha"}}
	slots := make(textGroupSlots, 8)
	const fingerprint = 0xff01
	const hash = uint64(fingerprint)<<48 | 7
	alpha := slots.find(rows, 0, "alpha", hash)
	if alpha != 7 {
		t.Fatalf("initial position = %d, want 7", alpha)
	}
	slots[alpha] = textGroupSlot{tail: 1, fingerprint: fingerprint}
	beta := slots.find(rows, 0, "beta", hash)
	if beta != 0 {
		t.Fatalf("colliding position = %d, want 0 after wraparound", beta)
	}
	slots[beta] = textGroupSlot{tail: 2, fingerprint: fingerprint}
	slots[alpha].tail = 3
	if a, b := slots.find(rows, 0, "alpha", hash), slots.find(rows, 0, "beta", hash); a != alpha || b != beta {
		t.Fatalf("same-fingerprint lookup returned alpha=%d and beta=%d", a, b)
	}
}

func TestLinkedTextGroupRowsPreserveChainsAcrossIndexGrowth(t *testing.T) {
	const groupCount = 80
	rows := make([][]any, groupCount*3)
	for i := range groupCount {
		var key any = fmt.Sprint(i)
		if i == 0 {
			key = nil
		} else if i == 1 {
			key = ""
		}
		row := []any{key}
		rows[2*i], rows[2*i+1], rows[2*groupCount+i] = row, row, row
	}
	firstRows, next, err := linkTextGroupRows(t.Context(), rows, 0, 1, 1)
	if err != nil || len(firstRows) != groupCount {
		t.Fatalf("linking returned %d groups, err=%v", len(firstRows), err)
	}
	for i, first := range firstRows {
		wantFirst, wantLast := uint16(2*i+1), uint16(2*groupCount+i+1)
		if first != wantFirst || next[wantFirst-1] != wantFirst+1 || next[wantFirst] != wantLast || next[wantLast-1] != 0 {
			t.Fatalf("group %d starts at %d with links %d and %d, want %d, %d, %d", i, first, next[wantFirst-1], next[wantFirst], wantFirst, wantFirst+1, wantLast)
		}
	}
}

func profiledLinkedTextGroupPage(profile QueryProfile) bool {
	for _, stage := range profile.Stages {
		if stage.Detail == "bounded page over linked text groups" || stage.Detail == "rank keys over linked text groups" {
			return true
		}
	}
	return false
}

func profiledDeferredTextGroupPage(profile QueryProfile) bool {
	for _, stage := range profile.Stages {
		if stage.Detail == "accumulate remaining page projections" {
			return true
		}
	}
	return false
}
