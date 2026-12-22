package engine

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestTimeGroupKeyMatchesJSON(t *testing.T) {
	stamp := time.Date(2024, 2, 29, 13, 14, 15, 123456789, time.UTC)
	for _, v := range []time.Time{
		{}, stamp, stamp.Truncate(time.Second), stamp.Truncate(time.Millisecond),
		stamp.In(time.FixedZone("east", 20700)),
		stamp.In(time.FixedZone("west", -12600)),
		stamp.In(time.FixedZone("invalid", 86400)),
		stamp.AddDate(10000, 0, 0), stamp.AddDate(-3000, 0, 0),
	} {
		payload, _ := storage.JSONMarshal(v)
		want := fmt.Sprintf("key|J%d:%s", len(payload), payload)
		if got := string(writeFmtKeyPart([]byte("key|"), v)); got != want {
			t.Errorf("%v: key %q, want %q", v, got, want)
		}
	}
}

func TestDateTruncGroupingMatchesGeneral(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	execSQL(t, db, "CREATE TABLE events (ts TEXT, part TEXT)")
	execSQL(t, db, `INSERT INTO events VALUES
		('2024-02-29 12:34:56', 'DAY'), ('2024-02-29 12:34:56', 'MONTH'),
		('2024-02-29T13:34:56.123Z', 'DAY'), ('2024-02-02', 'MONTH'),
		('2024-02-29T13:34:56+05:45', 'DAY'), ('2024-02-29T13:34:56-03:30', 'DAY'),
		('2024-03-01', 'YEAR'), ('2025-01-01', NULL), (NULL, 'HOUR')`)
	for _, unit := range []string{"'year'", "'Quarter'", "'MONTH'", "'Week'", "'day'", "'HOUR'", "part"} {
		query := "SELECT DATE_TRUNC(" + unit + ", ts) AS bucket, COUNT(*) AS n FROM %s GROUP BY DATE_TRUNC(" + unit + ", ts)"
		got := execSQL(t, db, fmt.Sprintf(query, "events"))
		want := execSQL(t, db, fmt.Sprintf(query, "(SELECT * FROM events) AS source"))
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %v, want %v", unit, got.Rows, want.Rows)
		}
	}
	// Even when a group already exists, invalid fields after its prefix
	// must be reported.
	execSQL(t, db, "INSERT INTO events VALUES ('2024-02-29 25:00:00', 'MONTH')")
	execExpectError(t, db, "SELECT COUNT(*) FROM events GROUP BY DATE_TRUNC('MONTH', ts)")
}
