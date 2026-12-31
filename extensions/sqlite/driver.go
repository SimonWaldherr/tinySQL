// Package sqlite registers the optional pure-Go SQLite driver with
// database/sql under "sqlite". Import it for its side effect in a program
// built with -tags=sqliteimport. The native readers need no registration.
package sqlite

import _ "modernc.org/sqlite"
