package engine

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRAGProjectedSQLMatchesGeneralPath(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, "CREATE TABLE rag_hits (ID INT PRIMARY KEY, body TEXT, embedding VECTOR)")
	execSQL(t, db, "INSERT INTO rag_hits VALUES (1,'alpha first','[1,0]'),(2,'alpha second','[0,1]'),(3,'beta','[-1,0]')")
	const vector = "RAG_SEARCH('rag_hits','embedding','[1,0]',3)"
	const hybrid = "HYBRID_SEARCH('rag_hits','embedding','body','alpha','[1,0]',3)"
	const sparse = `RAG_SEARCH('rag_hits','embedding','[1,0]',3,'{"text_query":"alpha","text_column":"body","key_columns":["id"]}')`
	const diagnostics = "id, _rrf_rank, _rrf_score, _vec_rank, _vec_distance, _vec_similarity, _fts_rank, _fts_score"
	for _, tc := range []struct{ fields, source, order string }{
		{"h.ID AS item, _vec_similarity", vector, "ORDER BY h._vec_rank LIMIT 1 OFFSET 1"},
		{"h.ID, _vec_distance AS score", vector, "ORDER BY score DESC"},
		{"id, h._rrf_score", hybrid, "ORDER BY _rrf_rank"},
		{"h.id AS item, _rrf_rank", sparse, "ORDER BY h.body DESC"},
		{diagnostics, hybrid, "ORDER BY _rrf_rank"},
		{diagnostics, sparse, ""},
		{diagnostics, "HYBRID_SEARCH('rag_hits','embedding','body','alpha','[1,0]',2)", ""},
		{"h._rrf_rnak", hybrid, ""},
		{"id, _vec_rank", "RAG_SEARCH('rag_hits','embedding','[0,0]',3)", ""},
	} {
		prefix := "SELECT " + tc.fields + " FROM " + tc.source + " AS h "
		query := prefix + tc.order
		got, err := Execute(t.Context(), db, "default", mustParse(query))
		// An outer predicate requires the full retrieval row.
		want, refErr := Execute(t.Context(), db, "default", mustParse(prefix+"WHERE 1 = 1 "+tc.order))
		if fmt.Sprint(err) != fmt.Sprint(refErr) || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v/%v, want %v/%v", query, got, err, want, refErr)
		}
	}
	env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
	for _, source := range []string{vector, hybrid, sparse} {
		stmt := mustParse("SELECT h.id FROM " + source + " AS h").(*Select)
		rows, err := resolveTableFunc(env, stmt)
		if err != nil || len(rows) != 3 || len(rows[0]) != 1 || rows[0]["h.id"] == nil {
			t.Fatalf("%s did not project the ID alone: %v/%v", source, rows, err)
		}
	}
}

func TestHybridProjectedBranchScores(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, "CREATE TABLE branch_hits (id INT PRIMARY KEY, body TEXT, embedding VECTOR)")
	execSQL(t, db, "INSERT INTO branch_hits VALUES (1,'alpha',NULL),(2,'beta','[1,0]')")
	const source = "VEC_HYBRID_SEARCH('branch_hits','embedding','body','alpha','[1,0]',2) AS h"
	const query = "SELECT h.id, h._vec_rank, h._fts_rank, h._vec_distance, h._fts_score FROM " + source
	env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
	rows, err := resolveTableFunc(env, mustParse(query).(*Select))
	if err != nil || len(rows) != 2 {
		t.Fatalf("projected hits: %v / %v", rows, err)
	}
	for _, row := range rows {
		if len(row) != 5 || (row["h.id"] != 1 && row["h.id"] != 2) {
			t.Fatalf("unexpected projected columns: %v", row)
		}
		if row["h.id"] == 1 && (row["h._fts_rank"] != 1 || row["h._fts_score"] == nil ||
			row["h._vec_rank"] != nil || row["h._vec_distance"] != nil) {
			t.Fatalf("text-only hit: %v", row)
		}
		if row["h.id"] == 2 && (row["h._vec_rank"] != 1 || row["h._vec_distance"] != 0.0 ||
			row["h._fts_rank"] != nil || row["h._fts_score"] != nil) {
			t.Fatalf("vector-only hit: %v", row)
		}
	}
	// A stored value wins over an absent branch, but an actual score
	// still overrides the stored field on rows returned by that branch.
	execSQL(t, db, "ALTER TABLE branch_hits ADD COLUMN _fts_rank INT")
	execSQL(t, db, "UPDATE branch_hits SET _fts_rank = 42")
	got := execSQL(t, db, "SELECT h.id AS id, h._fts_rank AS r FROM "+source+" ORDER BY id")
	if len(got.Rows) != 2 || got.Rows[0]["r"] != 1 || got.Rows[1]["r"] != 42 {
		t.Fatalf("column collision: %v", got.Rows)
	}
}
