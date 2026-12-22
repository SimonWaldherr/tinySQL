// Benchmarks for per-row scalar function evaluation — the dispatch overhead
// (registry lookup, argument marshalling) plus the string-function
// implementations themselves (REPLACE, TRIM, LEFT, SUBSTR, UPPER, CONCAT,
// INSTR). LENGTH approximates pure call overhead: its body is one len().
// All queries run over the shared 20,000-row perf table; projection and WHERE
// variants exercise the raw fast path's evalRawFuncCall on both sides.
package engine

import "testing"

func BenchmarkScalarLengthProjection(b *testing.B) {
	db := setupPerfTable(b, 20000)
	runBench(b, db, `SELECT LENGTH(note) FROM t`)
}

func BenchmarkScalarUpperProjection(b *testing.B) {
	db := setupPerfTable(b, 20000)
	runBench(b, db, `SELECT UPPER(note) FROM t`)
}

func BenchmarkScalarReplaceProjection(b *testing.B) {
	db := setupPerfTable(b, 20000)
	runBench(b, db, `SELECT REPLACE(note, 'number', 'nr') FROM t`)
}

func BenchmarkScalarTrimProjection(b *testing.B) {
	db := setupPerfTable(b, 20000)
	runBench(b, db, `SELECT TRIM(note) FROM t`)
}

func BenchmarkScalarLeftProjection(b *testing.B) {
	db := setupPerfTable(b, 20000)
	runBench(b, db, `SELECT LEFT(note, 8) FROM t`)
}

func BenchmarkScalarSubstrProjection(b *testing.B) {
	db := setupPerfTable(b, 20000)
	runBench(b, db, `SELECT SUBSTR(note, 6, 12) FROM t`)
}

func BenchmarkScalarConcatProjection(b *testing.B) {
	db := setupPerfTable(b, 20000)
	runBench(b, db, `SELECT CONCAT(grp, '-', sub) FROM t`)
}

func BenchmarkScalarInstrWhere(b *testing.B) {
	db := setupPerfTable(b, 20000)
	runBench(b, db, `SELECT id FROM t WHERE INSTR(note, 'number 123') > 0`)
}

func BenchmarkScalarLengthWhere(b *testing.B) {
	db := setupPerfTable(b, 20000)
	runBench(b, db, `SELECT id FROM t WHERE LENGTH(note) > 28`)
}

func BenchmarkScalarNestedUpperLower(b *testing.B) {
	db := setupPerfTable(b, 20000)
	runBench(b, db, `SELECT LOWER(UPPER(note)) FROM t`)
}

func BenchmarkTextCleanup(b *testing.B) {
	db := regexpComparisonDB(b, 50000)
	for _, tc := range []struct{ name, filter string }{
		{"SplitPart", "SPLIT_PART(body, '_', 1) = 'ERROR'"},
		{"Replace", "STARTS_WITH(REPLACE(body, 'ERROR_', 'WARN_'), 'WARN_')"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			runBench(b, db, "SELECT COUNT(*) FROM events WHERE "+tc.filter)
		})
	}
}

func BenchmarkFunctionScan(b *testing.B) {
	db := columnarFixture(b, 32768, 5)
	table, err := db.Get("default", "batch_facts")
	if err != nil {
		b.Fatal(err)
	}
	for i, row := range table.Rows {
		row[4] = " -_ Example Text _- "
		if i%13 == 0 {
			row[4] = nil
		}
	}
	for _, tc := range []struct{ name, query string }{
		{"Trim", "SELECT SUM(LENGTH(TRIM(padding4, ' -_'))) FROM batch_facts"},
		{"LeftTrim", "SELECT SUM(LENGTH(LTRIM(padding4, ' -_'))) FROM batch_facts"},
		{"UpperTrim", "SELECT COUNT(*) FROM batch_facts WHERE UPPER(TRIM(padding4, ' -_')) = 'EXAMPLE TEXT'"},
		{"CaseLength", "SELECT AVG(LENGTH(UPPER(TRIM(COALESCE(padding4, ''))))) FROM batch_facts"},
		{"Coalesce", "SELECT AVG(COALESCE(amount, 0)) FROM batch_facts"},
		{"Max", "SELECT MAX(amount) FROM batch_facts"},
		{"Avg", "SELECT AVG(amount) FROM batch_facts"},
		{"Stats", "SELECT MIN(amount), MAX(amount), AVG(amount), SUM(amount), COUNT(amount) FROM batch_facts"},
		{"GroupedStats", "SELECT grp, MIN(amount), MAX(amount), AVG(amount), COUNT(amount) FROM batch_facts GROUP BY grp"},
	} {
		b.Run(tc.name, func(b *testing.B) { runBench(b, db, tc.query) })
	}
}
