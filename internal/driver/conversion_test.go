package driver

import (
	"database/sql"
	"math"
	"testing"
)

func TestPreparedTextCleanup(t *testing.T) {
	db := orderByFixture(t)
	stmt, err := db.Prepare(`SELECT TRY_CAST(REPLACE(TRIM(?), ',', '.') AS FLOAT),
		SUBSTR(?, -?), OCTET_LENGTH(?) FROM t WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for _, tc := range []struct {
		input, text string
		n           int
		amount      sql.NullFloat64
		suffix      string
	}{
		{" 12,50 ", "Köln", 3, sql.NullFloat64{Float64: 12.5, Valid: true}, "öln"},
		{"n/a", "a🙂", 1, sql.NullFloat64{}, "🙂"},
		{"0", "é", 5, sql.NullFloat64{Valid: true}, "é"},
	} {
		var amount sql.NullFloat64
		var suffix string
		var size int
		if err := stmt.QueryRow(tc.input, tc.text, tc.n, tc.text).Scan(&amount, &suffix, &size); err != nil {
			t.Fatal(err)
		}
		if amount != tc.amount || suffix != tc.suffix || size != len(tc.text) {
			t.Errorf("%+v: got %v, %q, %d", tc, amount, suffix, size)
		}
	}
}

func TestSQLPreparedConversions(t *testing.T) {
	db := orderByFixture(t)
	stmt, err := db.Prepare(`SELECT CONVERT(TEXT, TRY_CONVERT(DATE, ?, ?), 23), TRY_CONVERT(BIGINT, ?), DATEPART(iso_year, CONVERT(DATE, ?, 23)) FROM t WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for _, tc := range []struct {
		date, number, isoDate string
		style                 int
		wantDate              sql.NullString
		wantNumber            sql.NullInt64
		wantISOYear           int
	}{
		{"31.12.2024", "42", "2021-01-01", 104, sql.NullString{String: "2024-12-31", Valid: true}, sql.NullInt64{Int64: 42, Valid: true}, 2020},
		{"bad", "bad", "2025-01-01", 104, sql.NullString{}, sql.NullInt64{}, 2025},
		{"02/29/2024", "9223372036854775807", "2024-12-31", 101, sql.NullString{String: "2024-02-29", Valid: true}, sql.NullInt64{Int64: math.MaxInt64, Valid: true}, 2025},
	} {
		var date sql.NullString
		var number sql.NullInt64
		var isoYear int
		if err := stmt.QueryRow(tc.date, tc.style, tc.number, tc.isoDate).Scan(&date, &number, &isoYear); err != nil {
			t.Fatal(err)
		}
		if date != tc.wantDate || number != tc.wantNumber || isoYear != tc.wantISOYear {
			t.Fatalf("date=%v number=%v ISO year=%d; want %v, %v, %d", date, number, isoYear, tc.wantDate, tc.wantNumber, tc.wantISOYear)
		}
	}
}
