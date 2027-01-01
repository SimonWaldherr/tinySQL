package engine

import (
	"math"
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestUpsertAssignmentIdentity(t *testing.T) {
	for _, tc := range []struct {
		a, b any
		same bool
	}{
		{int(1), int64(1), false},
		{float64(0), math.Copysign(0, -1), false},
		{[]byte(nil), []byte{}, false},
		{[]byte("ab"), []byte("ab"), true},
		{[]byte("ab"), []byte("ac"), false},
		{nil, nil, true},
		{nil, []byte(nil), false},
		{"1", 1, false},
	} {
		if got := unchangedAssignments([]any{1, tc.a}, []any{1, tc.b}, []int{0, 1}); got != tc.same {
			t.Errorf("%#v -> %#v: identical = %t", tc.a, tc.b, got)
		}
	}
}

func TestUpsertRollsBackOnWALFailure(t *testing.T) {
	for _, mode := range []storage.StorageMode{storage.ModeWAL, storage.ModeAdvancedWAL} {
		t.Run(mode.String(), func(t *testing.T) {
			db, err := storage.OpenDB(storage.StorageConfig{Mode: mode, Path: filepath.Join(t.TempDir(), "items.db")})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			execSQL(t, db, "CREATE TABLE items (id INT PRIMARY KEY, val TEXT)")
			execSQL(t, db, "INSERT INTO items VALUES (1,'before')")
			if mode == storage.ModeWAL {
				err = db.WAL().Close()
			} else {
				err = db.AdvancedWAL().Close()
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, q := range []string{"INSERT INTO items VALUES (1,'after') ON CONFLICT(id) DO UPDATE SET val=excluded.val", "INSERT INTO items VALUES (2,'new')"} {
				if _, err := Execute(t.Context(), db, "default", mustParse(q)); err == nil {
					t.Fatalf("write accepted with closed WAL: %s", q)
				}
				rows := execSQL(t, db, "SELECT val FROM items").Rows
				if len(rows) != 1 || rows[0]["val"] != "before" {
					t.Fatalf("uncommitted rows: %v", rows)
				}
			}
		})
	}
}
