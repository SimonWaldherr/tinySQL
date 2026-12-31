// Package sqlitetest gates comparison fixtures on a registered SQLite driver.
// Import it only in tests so the native engine stays independent of database/sql.
package sqlitetest

import (
	"database/sql"
	"slices"
	"testing"
)

var required bool

// Available lets mixed benchmarks avoid preparing the SQLite fixture when
// only the native sub-benchmarks can run.
func Available() bool { return slices.Contains(sql.Drivers(), "sqlite") }

// Require skips only the current test or sub-benchmark. The comparison
// suite must fail if its driver is missing, even when run with a filter.
func Require(t testing.TB) {
	t.Helper()
	if Available() {
		return
	}
	const hint = "SQLite driver missing, run scripts/with-sqlite.sh go test -tags=sqliteimport,sqlitecompare"
	if required {
		t.Fatal(hint)
	}
	t.Skip(hint)
}
