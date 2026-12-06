package driver_test

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/SimonWaldherr/tinySQL/testutil"
)

type compatInt int32
type compatText string
type compatValuer struct{ ValueText string }

func (v compatValuer) Value() (driver.Value, error) { return v.ValueText, nil }

type compatErrorValuer struct{}

var errCompatValue = errors.New("value conversion failed")

func (compatErrorValuer) Value() (driver.Value, error) { return nil, errCompatValue }

func TestDatabaseSQLValueCompatibility(t *testing.T) {
	db := testutil.Open(t)
	text := "O'Reilly"
	var nilText *string
	var nilValue *compatValuer
	for _, q := range []string{"SELECT ? AS value", "SELECT $1 AS value", "SELECT $1 AS value /* __tinysql_prepared_param_ */"} {
		for _, tc := range []struct {
			name  string
			input any
			want  any
		}{
			{"null valid", sql.NullString{String: "valid", Valid: true}, "valid"},
			{"null invalid", sql.NullString{}, nil},
			{"custom valuer", compatValuer{ValueText: "converted"}, "converted"},
			{"nil valuer", nilValue, nil},
			{"pointer", &text, text},
			{"nil pointer", nilText, nil},
			{"integer alias", compatInt(42), int64(42)},
			{"text alias", compatText("alias"), "alias"},
		} {
			t.Run(q+"/"+tc.name, func(t *testing.T) {
				var got any
				if err := db.QueryRow(q, tc.input).Scan(&got); err != nil {
					t.Fatal(err)
				}
				if got != tc.want {
					t.Fatalf("got %#v (%T), want %#v (%T)", got, got, tc.want, tc.want)
				}
			})
		}
		var got any
		if err := db.QueryRow(q, compatErrorValuer{}).Scan(&got); !errors.Is(err, errCompatValue) {
			t.Fatalf("valuer error lost: %v", err)
		}
	}
}

// Custom Scanner implementations must receive the same supported values as
// ordinary database/sql Scan destinations.
type compatScanner string

func (s *compatScanner) Scan(v any) error {
	text, ok := v.(string)
	if !ok {
		return fmt.Errorf("unexpected scanner value %T", v)
	}
	*s = compatScanner(text)
	return nil
}
func TestDatabaseSQLScannerCompatibility(t *testing.T) {
	db := testutil.Open(t)
	var got compatScanner
	if err := db.QueryRow("SELECT ?", "scanned").Scan(&got); err != nil || got != "scanned" {
		t.Fatalf("got %q err=%v", got, err)
	}
}

func TestDatabaseSQLTimestampTextCompatibility(t *testing.T) {
	db := testutil.Open(t, "CREATE TABLE times (id INT, value TIMESTAMP)")
	want := time.Date(2026, 9, 8, 12, 34, 56, 123456789, time.UTC)
	if _, err := db.Exec("INSERT INTO times VALUES (?, ?)", 1, want); err != nil {
		t.Fatal(err)
	}
	var got string
	if err := db.QueryRow("SELECT value FROM times WHERE id = ?", 1).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want.Format(time.RFC3339Nano) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestDatabaseSQLNamedParameters(t *testing.T) {
	db := testutil.Open(t, "CREATE TABLE items (id INT PRIMARY KEY, label TEXT, payload BLOB)")
	ctx := t.Context()
	const label = "O'Reilly :ignored ?"
	if _, err := db.ExecContext(ctx, "INSERT INTO items VALUES (:id, :label, :payload)",
		sql.Named("payload", []byte{0, 0xff}), sql.Named("label", compatValuer{ValueText: label}), sql.Named("id", 1)); err != nil {
		t.Fatal(err)
	}
	var text, literal string
	var payload []byte
	err := db.QueryRowContext(ctx, `SELECT label, payload, ':id?' AS ":literal"
		FROM items WHERE id = :id AND id <= :id /* :missing $2 ? */`, sql.Named("id", 1)).Scan(&text, &payload, &literal)
	if err != nil || text != label || string(payload) != "\x00\xff" || literal != ":id?" {
		t.Fatalf("got %q, %x, %q, %v", text, payload, literal, err)
	}

	stmt, err := db.PrepareContext(ctx, "UPDATE items SET label = :label WHERE id = :id RETURNING label")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	if err := stmt.QueryRowContext(ctx, sql.Named("id", 1), sql.Named("label", "updated")).Scan(&text); err != nil || text != "updated" {
		t.Fatalf("prepared RETURNING: %q, %v", text, err)
	}
	if _, err := stmt.ExecContext(ctx, sql.Named("label", "discarded")); err == nil || !strings.Contains(err.Error(), `missing named parameter "id"`) {
		t.Fatalf("prepared missing argument: %v", err)
	}
	if _, err := stmt.ExecContext(ctx, sql.Named("label", "discarded"), sql.Named("label", "also discarded")); err == nil || !strings.Contains(err.Error(), "more than one argument") {
		t.Fatalf("prepared duplicate argument: %v", err)
	}
	if err := db.QueryRowContext(ctx, "SELECT label FROM items").Scan(&text); err != nil || text != "updated" {
		t.Fatalf("failed binding changed the row: %q, %v", text, err)
	}
	page, err := db.PrepareContext(ctx, "SELECT label FROM items ORDER BY id LIMIT :size")
	if err != nil {
		t.Fatal(err)
	}
	defer page.Close()
	if err := page.QueryRowContext(ctx, sql.Named("size", 1)).Scan(&text); err != nil || text != "updated" {
		t.Fatalf("prepared LIMIT: %q, %v", text, err)
	}

	for _, tc := range []struct {
		query string
		args  []any
		want  string
	}{
		{"SELECT ?", []any{sql.Named("id", 1)}, "matching :name placeholder"},
		{"SELECT :id, ?", []any{sql.Named("id", 1), 2}, "cannot mix"},
		{"SELECT :id, $1", []any{sql.Named("id", 1)}, "cannot mix"},
		{"SELECT :id", []any{1}, "require named parameters"},
		{"SELECT :id", []any{sql.Named("ID", 1)}, `unused named parameter "ID"`},
		{"SELECT :id", nil, `missing named parameter "id"`},
	} {
		var value any
		if err := db.QueryRowContext(ctx, tc.query, tc.args...).Scan(&value); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: want %q, got %v", tc.query, tc.want, err)
		}
	}
}

func TestDatabaseSQLValuerFailureDoesNotWrite(t *testing.T) {
	db := testutil.Open(t, "CREATE TABLE items (value TEXT)")
	if _, err := db.Exec("INSERT INTO items VALUES (?)", compatErrorValuer{}); !errors.Is(err, errCompatValue) {
		t.Fatalf("valuer error lost: %v", err)
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM items").Scan(&count); err != nil || count != 0 {
		t.Fatalf("failed conversion wrote data: count=%d err=%v", count, err)
	}
}
