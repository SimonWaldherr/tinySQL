package driver

import (
	"bytes"
	"database/sql"
	"database/sql/driver"
	"math"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type badCompatValuer struct{}

func (badCompatValuer) Value() (driver.Value, error) { return []int{1}, nil }

type blobCompatValuer []byte

func (b blobCompatValuer) Value() (driver.Value, error) { return []byte(b), nil }

type modifyingKeyValuer struct{ input []byte }

func (v modifyingKeyValuer) Value() (driver.Value, error) {
	clear(v.input)
	return "key", nil
}

func TestPreparedUpsertDetachesBlobDuringArgumentCheck(t *testing.T) {
	db, err := sql.Open("tinysql", "mem://?tenant=prepared_upsert_blob")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE VIRTUAL TABLE kv USING keyvalue`); err != nil {
		t.Fatal(err)
	}
	upsert, err := db.Prepare(`INSERT INTO kv (value, key) VALUES (?, ?)
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`)
	if err != nil {
		t.Fatal(err)
	}
	defer upsert.Close()
	for _, value := range []byte{1, 2} {
		input := []byte{value, 255}
		if _, err := upsert.Exec(input, modifyingKeyValuer{input}); err != nil {
			t.Fatal(err)
		}
		var got []byte
		if err := db.QueryRow(`SELECT value FROM kv WHERE key = 'key'`).Scan(&got); err != nil || !bytes.Equal(got, []byte{value, 255}) {
			t.Fatalf("stored BLOB after later argument mutated input = %x, err %v", got, err)
		}
	}
}

func TestPreparedInsertAndUpsertReuseCheckedBlobWithoutSharingCells(t *testing.T) {
	for _, tc := range []struct {
		name        string
		conflict    string
		embedded    bool
		withTrigger bool
	}{
		{name: "insert/managed"},
		{name: "insert/embedded", embedded: true},
		{name: "insert/trigger", withTrigger: true},
		{name: "upsert/managed", conflict: " ON CONFLICT (key) DO UPDATE SET value = excluded.value"},
		{name: "upsert/embedded", conflict: " ON CONFLICT (key) DO UPDATE SET value = excluded.value", embedded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := storage.NewDB()
			defer db.Close()
			srv := newServer(db, cfg{tenant: "default"})
			if tc.embedded {
				srv = newEmbeddedServer(db)
			}
			c := &conn{srv: srv, tenant: "default"}
			ctx := t.Context()
			if _, err := c.execSQL(ctx, `CREATE VIRTUAL TABLE kv USING keyvalue`); err != nil {
				t.Fatal(err)
			}
			raw, err := c.Prepare(`INSERT INTO kv VALUES (?, ?)` + tc.conflict)
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			insert := raw.(*stmt)
			if tc.withTrigger {
				if _, err := c.execSQL(ctx, `CREATE TABLE audit (size INT)`); err != nil {
					t.Fatal(err)
				}
				if _, err := c.execSQL(ctx, `CREATE TRIGGER audit_insert AFTER INSERT ON kv
					BEGIN INSERT INTO audit VALUES (LENGTH(NEW.value)); END`); err != nil {
					t.Fatal(err)
				}
			}
			input := []byte{1, 2}
			args := []driver.NamedValue{{Ordinal: 1, Value: "a"}, {Ordinal: 2, Value: input}}
			if err := insert.CheckNamedValue(&args[1]); err != nil {
				t.Fatal(err)
			}
			if _, err := insert.ExecContext(ctx, args); err != nil {
				t.Fatal(err)
			}
			clear(input)
			table, err := db.Get("default", "kv")
			if err != nil {
				t.Fatal(err)
			}
			a := table.Rows[0][1].([]byte)
			checked, marked := args[1].Value.(*preparedInsertBlob)
			if marked == tc.embedded {
				t.Fatalf("checked BLOB has transfer marker = %t, embedded = %t", marked, tc.embedded)
			}
			if marked {
				transferred := &checked.value.([]byte)[0] == &a[0]
				if transferred == tc.withTrigger {
					t.Fatalf("stored BLOB transferred = %t, trigger = %t", transferred, tc.withTrigger)
				}
			}
			wantFirst := []byte{1, 2}
			if tc.embedded {
				// The embedding API can access the stored cell directly.
				a[0], wantFirst[0] = 9, 9
			}
			args[0].Value = "b"
			if _, err := insert.ExecContext(ctx, args); err != nil {
				t.Fatal(err)
			}
			b := table.Rows[1][1].([]byte)
			if !bytes.Equal(a, wantFirst) || !bytes.Equal(b, []byte{1, 2}) || &a[0] == &b[0] {
				t.Fatalf("checked argument did not produce independent values: %x and %x", a, b)
			}
			if tc.withTrigger {
				audit, err := db.Get("default", "audit")
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(audit.Rows, [][]any{{2}, {2}}) {
					t.Fatalf("trigger audit = %v, want both BLOB lengths", audit.Rows)
				}
			}
		})
	}
}

func TestPreparedUpsertBlobHandoffUsesDirectValuesSlots(t *testing.T) {
	c := &conn{srv: &server{}}
	raw, err := c.Prepare(`INSERT INTO kv VALUES (? || '', ?)
		ON CONFLICT (key) DO UPDATE SET value = ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	upsert := raw.(*stmt)
	for i, want := range []bool{false, true, false} {
		arg := driver.NamedValue{Ordinal: i + 1, Value: []byte{1}}
		if err := upsert.CheckNamedValue(&arg); err != nil {
			t.Fatal(err)
		}
		if _, marked := arg.Value.(*preparedInsertBlob); marked != want {
			t.Fatalf("argument %d transfer marker = %t, want %t", i+1, marked, want)
		}
	}
}

func TestPreparedRepeatedBlobOccurrencesRemainIndependent(t *testing.T) {
	p, err := buildPreparedQuery(`SELECT $1 AS a, $1 AS b`)
	if err != nil || p == nil {
		t.Fatalf("build prepared query: %v", err)
	}
	s := &stmt{c: &conn{}, prepared: p}
	input := []byte{1, 2}
	arg := driver.NamedValue{Ordinal: 1, Value: input}
	if err := s.CheckNamedValue(&arg); err != nil {
		t.Fatal(err)
	}
	exec, err := p.acquire()
	if err != nil {
		t.Fatal(err)
	}
	defer exec.release()
	p.bind(exec, []driver.NamedValue{arg})
	a, b := exec.params[0].Val.([]byte), exec.params[1].Val.([]byte)
	clear(a)
	if !bytes.Equal(b, []byte{1, 2}) || !bytes.Equal(input, []byte{1, 2}) {
		t.Fatalf("repeated placeholder shared its bytes, second = %x, input = %x", b, input)
	}
}

func TestDriverValueConversionBoundaries(t *testing.T) {
	for _, v := range []any{badCompatValuer{}, uint64(math.MaxUint64), make(chan int)} {
		if _, err := normalizeDriverArgument(v); err == nil {
			t.Fatalf("accepted invalid parameter %T", v)
		}
	}
	for _, v := range []any{map[string]any{"x": 1}, []float32{1, 2}, []float64{1, 2}, []any{1, "x"}, [2]int{1, 2}} {
		got, err := normalizeDriverArgument(v)
		if err != nil || !reflect.DeepEqual(got, v) {
			t.Fatalf("native extension %T: got %#v err=%v", v, got, err)
		}
	}
	input := blobCompatValuer{1, 2, 3}
	got, err := normalizeDriverArgument(input)
	if err != nil {
		t.Fatal(err)
	}
	input[0] = 9
	if !reflect.DeepEqual(got, []byte{1, 2, 3}) {
		t.Fatalf("valuer BLOB aliases input: %v", got)
	}
}

// Keep compile-time checks for the public database/sql extension contracts.
var (
	_ driver.Driver             = (*drv)(nil)
	_ driver.DriverContext      = (*drv)(nil)
	_ driver.Connector          = (*connector)(nil)
	_ driver.Conn               = (*conn)(nil)
	_ driver.ConnPrepareContext = (*conn)(nil)
	_ driver.ConnBeginTx        = (*conn)(nil)
	_ driver.ExecerContext      = (*conn)(nil)
	_ driver.QueryerContext     = (*conn)(nil)
	_ driver.NamedValueChecker  = (*conn)(nil)
	_ driver.Pinger             = (*conn)(nil)
	_ driver.SessionResetter    = (*conn)(nil)
	_ driver.Validator          = (*conn)(nil)
	_ driver.StmtExecContext    = (*stmt)(nil)
	_ driver.StmtQueryContext   = (*stmt)(nil)
	_ driver.NamedValueChecker  = (*stmt)(nil)
)
