//go:build sqliteimport && !js && !wasm && !baremetal

// Package sqliteconn is the boundary between the tagged SQLite adapters
// and a database/sql driver registered by the embedding application.
package sqliteconn

import (
	"database/sql"
	"errors"
	"net/url"
	"slices"

	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
)

func Available() bool { return slices.Contains(sql.Drivers(), "sqlite") }

func Open(dsn string) (*sql.DB, error) {
	if !Available() {
		return nil, errors.New("no SQLite driver registered: import github.com/SimonWaldherr/tinySQL/extensions/sqlite for its side effect")
	}
	return sql.Open("sqlite", dsn)
}

// OpenArchive uses the same snapshot policy as the native reader. Immutable
// SQLite connections ignore changes in a WAL or rollback journal.
func OpenArchive(path string) (*sql.DB, error) {
	if _, err := mbfile.SnapshotInfo(path); err != nil {
		return nil, err
	}
	return Open("file:" + url.PathEscape(path) + "?mode=ro&immutable=1&_pragma=trusted_schema(0)")
}
