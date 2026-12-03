package engine

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestOnConflictDirectExcludedColumns(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	ctx := t.Context()
	mustExec(t, db, ctx, `CREATE TABLE stock (id INT PRIMARY KEY, qty INT CHECK (qty <= 100), incoming TEXT, label TEXT DEFAULT 'default')`)
	mustExec(t, db, ctx, `INSERT INTO stock VALUES (1, 2, 'old', 'old')`)
	const upsert = `INSERT INTO stock (id, qty, incoming) VALUES (1, 0, %s)
		ON CONFLICT (id) DO UPDATE SET qty = EXCLUDED.incoming, label = excluded.label`
	rs := mustExec(t, db, ctx, fmt.Sprintf(upsert, "'12'")+` RETURNING qty, label`)
	want := []Row{{"qty": 12, "label": "default"}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("RETURNING rows = %v, want %v", rs.Rows, want)
	}
	if _, err := Execute(ctx, db, "default", mustParse(fmt.Sprintf(upsert, "'101'"))); err == nil || !strings.Contains(err.Error(), "CHECK constraint failed") {
		t.Fatalf("expected destination CHECK error, got %v", err)
	}
	const missing = `INSERT INTO stock (id, qty, incoming) VALUES (2, 0, 'new')
		ON CONFLICT (id) DO UPDATE SET qty = excluded.missing`
	mustExec(t, db, ctx, missing)
	if _, err := Execute(ctx, db, "default", mustParse(missing)); err == nil || !strings.Contains(err.Error(), "excluded.missing") {
		t.Fatalf("expected an unknown column error on conflict, got %v", err)
	}
	rs = mustExec(t, db, ctx, `SELECT qty, label FROM stock WHERE id = 1`)
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("rows after failed UPSERT = %v, want %v", rs.Rows, want)
	}
}

func TestOnConflictKeepsOwnedExcludedBlob(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	ctx := t.Context()
	mustExec(t, db, ctx, `CREATE VIRTUAL TABLE kv USING keyvalue`)
	mustExec(t, db, ctx, `INSERT INTO kv VALUES ('a', X'00')`)
	table, err := db.Get("default", "kv")
	if err != nil {
		t.Fatal(err)
	}
	oldRow := table.Rows[0]
	upsert := mustParse(`INSERT INTO kv VALUES ('a', X'01ff')
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`).(*Insert)
	payload := upsert.Rows[0][1].(*Literal).Val.([]byte)
	if _, err := Execute(ctx, db, "default", upsert); err != nil {
		t.Fatal(err)
	}
	if got := oldRow[1].([]byte); !bytes.Equal(got, []byte{0}) {
		t.Fatalf("old row changed after UPSERT: %x", got)
	}
	clear(payload)
	invalid := mustParse(`INSERT INTO kv VALUES ('a', X'00')
		ON CONFLICT (key) DO UPDATE SET value = excluded.key`)
	if _, err := Execute(ctx, db, "default", invalid); err == nil || !strings.Contains(err.Error(), "cannot convert string to BLOB") {
		t.Fatalf("expected destination BLOB coercion error, got %v", err)
	}
	rs := mustExec(t, db, ctx, `SELECT value FROM kv WHERE key = 'a'`)
	if got := rs.Rows[0]["value"].([]byte); !bytes.Equal(got, []byte{1, 255}) {
		t.Fatalf("stored BLOB after clearing the input = %x, want 01ff", got)
	}
}

func TestCompactUpsertChecksOwnedBlobLimit(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	ctx := t.Context()
	mustExec(t, db, ctx, `CREATE VIRTUAL TABLE kv USING keyvalue`)
	mustExec(t, db, ctx, `INSERT INTO kv VALUES ('a', X'01')`)
	upsert := mustParse(`INSERT INTO kv VALUES ('a', X'00')
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`).(*Insert)
	upsert.Rows[0][1].(*Literal).BindValue(make([]byte, MaxBlobBytes+1), true)
	if _, err := Execute(ctx, db, "default", upsert); err == nil || !strings.Contains(err.Error(), "maximum is") {
		t.Fatalf("expected BLOB size error, got %v", err)
	}
	rs := mustExec(t, db, ctx, `SELECT value FROM kv WHERE key = 'a'`)
	if got := rs.Rows[0]["value"].([]byte); !bytes.Equal(got, []byte{1}) {
		t.Fatalf("stored BLOB after rejected UPSERT = %x, want 01", got)
	}
}

func TestOnConflictMaintainsAssignedSecondaryIndexColumns(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	ctx := t.Context()
	mustExec(t, db, ctx, `CREATE TABLE stock (id INT PRIMARY KEY, category TEXT, sku TEXT, qty INT)`)
	mustExec(t, db, ctx, `CREATE UNIQUE INDEX stock_sku ON stock(category, sku)`)
	mustExec(t, db, ctx, `INSERT INTO stock VALUES (1, 'a', 'one', 5), (2, 'a', 'two', 10)`)
	const setQty = `INSERT INTO stock VALUES (1, 'b', 'two', 7)
		ON CONFLICT (id) DO UPDATE SET qty = excluded.qty`
	mustExec(t, db, ctx, setQty)
	const setSKU = `ON CONFLICT (id) DO UPDATE SET sku = excluded.sku`
	duplicate := mustParse(`INSERT INTO stock VALUES (1, 'b', 'two', 0) ` + setSKU)
	if _, err := Execute(ctx, db, "default", duplicate); err == nil || !strings.Contains(err.Error(), "duplicate key") {
		t.Fatalf("expected duplicate secondary index key, got %v", err)
	}
	read := func(sql string, want []Row) {
		t.Helper()
		if got := mustExec(t, db, ctx, sql).Rows; !slices.EqualFunc(got, want, func(a, b Row) bool { return reflect.DeepEqual(a, b) }) {
			t.Fatalf("%s: rows = %v, want %v", sql, got, want)
		}
	}
	const original = `SELECT id, qty FROM stock WHERE category = 'a' AND sku = 'one'`
	want := []Row{{"id": 1, "qty": 7}}
	read(original, want)
	mustExec(t, db, ctx, `INSERT INTO stock VALUES (1, 'b', 'three', 0) `+setSKU)
	read(original, nil)
	read(`SELECT id, qty FROM stock WHERE category = 'a' AND sku = 'three'`, want)

	table, err := db.Get("default", "stock")
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, ctx, `INSERT INTO stock VALUES (3, 'a', 'fresh', 11)
		ON CONFLICT (id) DO UPDATE SET qty = excluded.qty`)
	fresh, err := table.LookupSecondaryIndexPoint(table.Indexes["stock_sku"], []any{"a", "fresh"})
	if err != nil || len(fresh) != 1 || table.Rows[fresh[0]][0] != 3 {
		t.Fatalf("secondary index after UPSERT append = %v, err %v", fresh, err)
	}
	// Embedders can submit row slices directly. Keep the existing index
	// error if a stored row is missing an indexed cell.
	table.Rows[0] = table.Rows[0][:2]
	if _, err := Execute(ctx, db, "default", mustParse(setQty)); err == nil || !strings.Contains(err.Error(), "row lacks indexed column") {
		t.Fatalf("expected ragged row index error, got %v", err)
	}
}

func TestCompactUpsertRollbackAcrossDatabases(t *testing.T) {
	for _, seed := range []byte{0x10, 0x20} {
		t.Run(fmt.Sprintf("%x", seed), func(t *testing.T) {
			t.Parallel()
			db := storage.NewDB()
			defer db.Close()
			ctx := t.Context()
			mustExec(t, db, ctx, `CREATE VIRTUAL TABLE kv USING keyvalue`)
			mustExec(t, db, ctx, `INSERT INTO kv VALUES ('key', X'00')`)
			mustExec(t, db, ctx, `CREATE TABLE audit (key TEXT)`)
			mustExec(t, db, ctx, `CREATE TABLE plain_keys (key TEXT PRIMARY KEY)`)
			plainInsert := mustParse(`INSERT INTO plain_keys VALUES ('plain')`)
			if _, err := Execute(ctx, db, "default", plainInsert); err != nil {
				t.Fatal(err)
			}
			const upsert = `INSERT INTO kv VALUES ('key', X'%02x')
				ON CONFLICT (key) DO UPDATE SET value = excluded.value`
			fail := mustParse(fmt.Sprintf(upsert, 0xff) + ` RETURNING missing`)
			for i := range 8 {
				switch i {
				case 3:
					mustExec(t, db, ctx, `CREATE TRIGGER audit_update AFTER UPDATE ON kv
						BEGIN INSERT INTO audit VALUES (NEW.key); END`)
				case 4:
					mustExec(t, db, ctx, `DROP TRIGGER audit_update`)
				}
				want := seed + byte(i)
				mustExec(t, db, ctx, fmt.Sprintf(upsert, want))
				if _, err := Execute(ctx, db, "default", fail); err == nil || !strings.Contains(err.Error(), "missing") {
					t.Fatalf("expected RETURNING error, got %v", err)
				}
				if _, err := Execute(ctx, db, "default", plainInsert); err == nil || !strings.Contains(err.Error(), "duplicate") {
					t.Fatalf("expected duplicate from plain INSERT after UPSERT rollback, got %v", err)
				}
				rs := mustExec(t, db, ctx, `SELECT value FROM kv WHERE key = 'key'`)
				if len(rs.Rows) != 1 || !bytes.Equal(rs.Rows[0]["value"].([]byte), []byte{want}) {
					t.Fatalf("stored row after failed UPSERT = %v, want %02x", rs.Rows, want)
				}
			}
			if got := mustExec(t, db, ctx, `SELECT key FROM audit`).Rows; !reflect.DeepEqual(got, []Row{{"key": "key"}}) {
				t.Fatalf("trigger writes after compact and trigger-backed UPSERTs = %v", got)
			}
		})
	}
}

func TestCompactUpsertVerifiesPersistedProfileKey(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	mustExec(t, db, t.Context(), `CREATE VIRTUAL TABLE kv USING keyvalue (name, payload)`)
	mustExec(t, db, t.Context(), `INSERT INTO kv VALUES ('first', X'01'), ('other', X'02')`)
	snapshot, err := storage.SaveToBytes(db)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name        string
		key         string
		rowID       int
		swapRows    bool
		wantDerived bool
	}{
		{name: "verified hit", key: "first", rowID: 0},
		{name: "stale hit", key: "first", rowID: 1, swapRows: true, wantDerived: true},
		{name: "miss", key: "new", rowID: 2, wantDerived: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loaded, err := storage.LoadFromBytes(snapshot)
			if err != nil {
				t.Fatal(err)
			}
			defer loaded.Close()
			table, err := loaded.Get("default", "kv")
			if err != nil {
				t.Fatal(err)
			}
			if tc.swapRows {
				// Simulate a stale posting from an embedded caller.
				table.Rows[0], table.Rows[1] = table.Rows[1], table.Rows[0]
			}
			stmt := fmt.Sprintf(`INSERT INTO kv VALUES ('%s', X'03')
				ON CONFLICT (name) DO UPDATE SET payload = excluded.payload`, tc.key)
			mustExec(t, loaded, t.Context(), stmt)
			if table.HasDerivedState() != tc.wantDerived {
				t.Fatalf("derived state present = %t, want %t", table.HasDerivedState(), tc.wantDerived)
			}
			if row := table.Rows[tc.rowID]; row[0] != tc.key || !bytes.Equal(row[1].([]byte), []byte{3}) {
				t.Fatalf("updated row = %v, want %q and 03", row, tc.key)
			}
			if !tc.wantDerived {
				failing := mustParse(strings.Replace(stmt, "X'03'", "X'04'", 1) + " RETURNING missing")
				if _, err := Execute(t.Context(), loaded, "default", failing); err == nil || !strings.Contains(err.Error(), "missing") {
					t.Fatalf("expected RETURNING error, got %v", err)
				}
				if !bytes.Equal(table.Rows[tc.rowID][1].([]byte), []byte{3}) {
					t.Fatalf("cached hit changed after a failed UPSERT: %v", table.Rows[tc.rowID])
				}
			}
		})
	}
}

func TestUpsertBatchReturningOwnsEachVersion(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	mustExec(t, db, t.Context(), "CREATE TABLE inventory (id INT PRIMARY KEY, qty INT, note TEXT)")
	mustExec(t, db, t.Context(), "INSERT INTO inventory VALUES (1, 10, 'initial')")
	rs := mustExec(t, db, t.Context(), `INSERT INTO inventory (id, qty, note)
		VALUES (1, 2, 'first'), (2, 5, 'new'), (1, 0, 'skip'), (1, 3, NULL), (2, 1, 'last')
		ON CONFLICT (id) DO UPDATE SET qty = inventory.qty + excluded.qty, note = excluded.note
		WHERE excluded.qty > 0 RETURNING id, qty, note`)
	want := []Row{
		{"id": 1, "qty": 12, "note": "first"},
		{"id": 2, "qty": 5, "note": "new"},
		{"id": 1, "qty": 15, "note": nil},
		{"id": 2, "qty": 6, "note": "last"},
	}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("RETURNING rows = %#v, want %#v", rs.Rows, want)
	}
}

func TestOnConflictDoUpdateAndTargetedDoNothing(t *testing.T) {
	ctx := context.Background()
	db := storage.NewDB()
	defer db.Close()

	exec := func(sql string) (*ResultSet, error) {
		stmt, err := NewParser(sql).ParseStatement()
		if err != nil {
			return nil, err
		}
		return Execute(ctx, db, "default", stmt)
	}
	mustExec := func(sql string) *ResultSet {
		t.Helper()
		rs, err := exec(sql)
		if err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
		return rs
	}

	mustExec(`CREATE TABLE inventory (
		id INT PRIMARY KEY,
		sku TEXT UNIQUE,
		qty INT NOT NULL CHECK (qty >= 0),
		note TEXT
	)`)

	mustExec(`INSERT INTO inventory VALUES (1, 'A1', 10, 'init')`)

	// Targeted DO NOTHING on PK.
	mustExec(`INSERT INTO inventory VALUES (1, 'A1', 99, 'skip') ON CONFLICT (id) DO NOTHING`)
	rs := mustExec(`SELECT qty, note FROM inventory WHERE id = 1`)
	if rs.Rows[0]["qty"] != 10 || rs.Rows[0]["note"] != "init" {
		t.Fatalf("expected row untouched after DO NOTHING, got %+v", rs.Rows[0])
	}

	// DO UPDATE on PK using excluded.* and existing column, plus RETURNING.
	rs = mustExec(`INSERT INTO inventory VALUES (1, 'A1', 5, 'restock'), (2, 'B2', 20, 'new')
		ON CONFLICT (id) DO UPDATE SET qty = inventory.qty + excluded.qty, note = excluded.note
		RETURNING id, qty, note`)
	if len(rs.Rows) != 2 {
		t.Fatalf("expected 2 RETURNING rows, got %d", len(rs.Rows))
	}
	if rs.Rows[0]["id"] != 1 || rs.Rows[0]["qty"] != 15 || rs.Rows[0]["note"] != "restock" {
		t.Fatalf("unexpected upserted row 0: %+v", rs.Rows[0])
	}
	if rs.Rows[1]["id"] != 2 || rs.Rows[1]["qty"] != 20 || rs.Rows[1]["note"] != "new" {
		t.Fatalf("unexpected inserted row 1: %+v", rs.Rows[1])
	}

	// DO UPDATE with WHERE filter that evaluates FALSE skips the update.
	rs = mustExec(`INSERT INTO inventory VALUES (1, 'A1', 999, 'ignored')
		ON CONFLICT (id) DO UPDATE SET qty = excluded.qty WHERE inventory.qty > 100
		RETURNING id`)
	if len(rs.Rows) != 0 {
		t.Fatalf("expected 0 RETURNING rows when DO UPDATE WHERE is false, got %d", len(rs.Rows))
	}
	rs = mustExec(`SELECT qty FROM inventory WHERE id = 1`)
	if rs.Rows[0]["qty"] != 15 {
		t.Fatalf("expected qty=15 unchanged, got %v", rs.Rows[0]["qty"])
	}

	// DO UPDATE on UNIQUE column (sku) with column list INSERT.
	mustExec(`INSERT INTO inventory (id, sku, qty, note) VALUES (99, 'B2', 3, 'via_sku')
		ON CONFLICT (sku) DO UPDATE SET qty = inventory.qty + excluded.qty, note = excluded.note`)
	rs = mustExec(`SELECT id, qty, note FROM inventory WHERE sku = 'B2'`)
	if len(rs.Rows) != 1 || rs.Rows[0]["id"] != 2 || rs.Rows[0]["qty"] != 23 || rs.Rows[0]["note"] != "via_sku" {
		t.Fatalf("unexpected row after UNIQUE conflict update: %+v", rs.Rows)
	}

	// The proposed rows pass CHECK, then a later conflict update fails it.
	// The statement must undo the earlier replacement as well.
	if _, err := exec(`INSERT INTO inventory VALUES (1, 'A1', 17, 'good'), (2, 'B2', 0, 'bad')
		ON CONFLICT (id) DO UPDATE SET qty = excluded.qty - 1`); err == nil || !strings.Contains(err.Error(), "CHECK constraint failed") {
		t.Fatalf("expected CHECK constraint failure on second DO UPDATE, got %v", err)
	}
	rs = mustExec(`SELECT id, qty FROM inventory ORDER BY id`)
	want := []Row{{"id": 1, "qty": 15}, {"id": 2, "qty": 23}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatalf("rows after failed batch = %v, want %v", rs.Rows, want)
	}

	// Invalid conflict target (non-unique column) is rejected.
	if _, err := exec(`INSERT INTO inventory VALUES (4, 'D4', 1, 'x') ON CONFLICT (note) DO NOTHING`); err == nil {
		t.Fatal("expected error for non-unique ON CONFLICT target")
	}

	// Composite unique index conflict target.
	mustExec(`CREATE TABLE pairs (a INT, b INT, val TEXT)`)
	mustExec(`CREATE UNIQUE INDEX idx_pairs_ab ON pairs (a, b)`)
	mustExec(`INSERT INTO pairs VALUES (1, 2, 'first')`)
	mustExec(`INSERT INTO pairs VALUES (1, 2, 'second') ON CONFLICT (a, b) DO UPDATE SET val = excluded.val`)
	rs = mustExec(`SELECT val FROM pairs WHERE a = 1 AND b = 2`)
	if len(rs.Rows) != 1 || rs.Rows[0]["val"] != "second" {
		t.Fatalf("unexpected composite upsert result: %+v", rs.Rows)
	}
}

// Unqualified column names in DO UPDATE SET and WHERE refer to the existing
// row, while excluded.* refers to the proposed one.
func TestOnConflictDoUpdateUnqualifiedColumns(t *testing.T) {
	ctx := context.Background()
	db := storage.NewDB()
	defer db.Close()

	exec := func(sql string) (*ResultSet, error) {
		stmt, err := NewParser(sql).ParseStatement()
		if err != nil {
			return nil, err
		}
		return Execute(ctx, db, "default", stmt)
	}
	mustExec := func(sql string) *ResultSet {
		t.Helper()
		rs, err := exec(sql)
		if err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
		return rs
	}

	mustExec(`CREATE TABLE stock (id INT PRIMARY KEY, qty INT, note TEXT)`)
	mustExec(`INSERT INTO stock VALUES (1, 5, 'a')`)
	mustExec(`INSERT INTO stock VALUES (1, 3, 'b') ON CONFLICT (id) DO UPDATE SET qty = qty + excluded.qty, note = excluded.note`)
	rs := mustExec(`SELECT qty, note FROM stock WHERE id = 1`)
	if rs.Rows[0]["qty"] != 8 || rs.Rows[0]["note"] != "b" {
		t.Fatalf("unqualified SET: got %+v, want qty=8 note=b", rs.Rows[0])
	}

	// The WHERE clause reads the existing row; FALSE leaves it unchanged.
	mustExec(`INSERT INTO stock VALUES (1, 100, 'c') ON CONFLICT (id) DO UPDATE SET qty = excluded.qty WHERE qty > 1000`)
	// Qualified and unqualified references to the same column agree.
	mustExec(`INSERT INTO stock VALUES (1, 1, 'd') ON CONFLICT (id) DO UPDATE SET note = note || '!' WHERE stock.qty < 100`)
	rs = mustExec(`SELECT qty, note FROM stock WHERE id = 1`)
	if rs.Rows[0]["qty"] != 8 || rs.Rows[0]["note"] != "b!" {
		t.Fatalf("unqualified WHERE: got %+v, want qty=8 note=b!", rs.Rows[0])
	}
}

// The proposed row is checked against CHECK constraints before the conflict
// lookup. A malformed row is therefore rejected even when DO NOTHING would
// otherwise skip it, the same way NOT NULL is already enforced first.
func TestOnConflictChecksProposedRowBeforeLookup(t *testing.T) {
	ctx := context.Background()
	db := storage.NewDB()
	defer db.Close()

	exec := func(sql string) (*ResultSet, error) {
		stmt, err := NewParser(sql).ParseStatement()
		if err != nil {
			return nil, err
		}
		return Execute(ctx, db, "default", stmt)
	}
	if _, err := exec(`CREATE TABLE guarded (id INT PRIMARY KEY, qty INT CHECK (qty >= 0))`); err != nil {
		t.Fatal(err)
	}
	if _, err := exec(`INSERT INTO guarded VALUES (1, 5)`); err != nil {
		t.Fatal(err)
	}
	if _, err := exec(`INSERT INTO guarded VALUES (1, -1) ON CONFLICT (id) DO NOTHING`); err == nil || !strings.Contains(err.Error(), "CHECK constraint failed") {
		t.Fatalf("expected CHECK failure for a conflicting malformed row, got %v", err)
	}
	if _, err := exec(`INSERT INTO guarded VALUES (1, 9) ON CONFLICT (id) DO NOTHING`); err != nil {
		t.Fatalf("well-formed conflicting row should be skipped: %v", err)
	}
}

// A DO UPDATE conflict is an UPDATE for trigger purposes: AFTER UPDATE sees the
// existing row as OLD and the upserted row as NEW, and the plain insert of a new
// key still fires AFTER INSERT.
func TestOnConflictDoUpdateFiresUpdateTriggers(t *testing.T) {
	ctx := context.Background()
	db := storage.NewDB()
	defer db.Close()
	exec := func(sql string) (*ResultSet, error) {
		stmt, err := NewParser(sql).ParseStatement()
		if err != nil {
			return nil, err
		}
		return Execute(ctx, db, "default", stmt)
	}
	for _, q := range []string{
		`CREATE TABLE acct (id INT PRIMARY KEY, bal INT)`,
		`CREATE TABLE audit (id INT, old_bal INT, new_bal INT)`,
		`CREATE TRIGGER acct_upd AFTER UPDATE ON acct BEGIN INSERT INTO audit VALUES (NEW.id, OLD.bal, NEW.bal); END`,
		`CREATE TRIGGER acct_ins AFTER INSERT ON acct BEGIN INSERT INTO audit VALUES (NEW.id, 0, NEW.bal); END`,
		`INSERT INTO acct VALUES (1, 10)`,
		`INSERT INTO acct VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET bal = acct.bal + excluded.bal`,
	} {
		if _, err := exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rs, err := exec(`SELECT id, old_bal, new_bal FROM audit`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 2 ||
		rs.Rows[0]["old_bal"] != 0 || rs.Rows[0]["new_bal"] != 10 ||
		rs.Rows[1]["old_bal"] != 10 || rs.Rows[1]["new_bal"] != 15 {
		t.Fatalf("unexpected audit rows: %+v", rs.Rows)
	}
}
