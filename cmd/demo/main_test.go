package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	_ "github.com/SimonWaldherr/tinySQL/driver"
)

func TestBuildDemo(t *testing.T) {
	// Generous on purpose. This shells out to the real toolchain, the link step
	// is not cached, and "go test ./..." runs several of these concurrently, so a
	// tight budget fails on a busy machine while the build itself is fine. The
	// bound is here to catch a hung toolchain, not to police build speed.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out := filepath.Join(t.TempDir(), "demo")
	if runtime.GOOS == "windows" {
		out += ".exe"
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", out, ".")
	cmd.Env = os.Environ()
	if outp, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, string(outp))
	}

	cmd = exec.CommandContext(ctx, out, "-seed=false", "-script", "-", "-output", "ndjson", "-timer")
	cmd.Stdin = strings.NewReader("CREATE TABLE t (x INT); INSERT INTO t VALUES (42); SELECT x FROM t;")
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	got, err := cmd.Output()
	if err != nil {
		t.Fatalf("demo failed: %v\n%s", err, &diagnostics)
	}
	if string(got) != "{\"x\":42}\n" {
		t.Fatalf("stdout = %q, want one NDJSON row", got)
	}
	if !strings.Contains(diagnostics.String(), "ms\n") {
		t.Fatalf("missing timing on stderr: %s", &diagnostics)
	}

	cmd = exec.CommandContext(ctx, out, "-quiet", "-script", "-", "-output", "csv")
	cmd.Stdin = strings.NewReader("SELECT order_id, event FROM order_audit ORDER BY order_id;")
	diagnostics.Reset()
	cmd.Stderr = &diagnostics
	got, err = cmd.Output()
	if err != nil || diagnostics.Len() != 0 {
		t.Fatalf("quiet script: %v, stderr = %q", err, diagnostics.String())
	}
	if want := "order_id,event\n101,created\n102,created\n103,created\n104,created\n"; string(got) != want {
		t.Fatalf("audit CSV = %q, want %q", got, want)
	}

	cmd = exec.CommandContext(ctx, out, "-quiet", "-seed=false", "-script", "-")
	cmd.Stdin = strings.NewReader("CREATE TABLE t (x INT); SELECT * FROM missing; SELECT 42;")
	diagnostics.Reset()
	cmd.Stderr = &diagnostics
	got, err = cmd.Output()
	if err == nil || len(got) != 0 || !strings.Contains(diagnostics.String(), "stdin, statement 2") {
		t.Fatalf("failed script: %v, stdout = %q, stderr = %q", err, got, diagnostics.String())
	}
}

// openMemDB opens a fresh in-memory tinySQL database for testing.
func openMemDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("tinysql", "mem://?tenant=default")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestSeedSampleData(t *testing.T) {
	db := openMemDB(t)
	exec := newExecutor(db, false, true, "table")
	if err := seedSampleData(exec); err != nil {
		t.Fatal(err)
	}
	for table, want := range map[string]int{
		"users": 3, "orders": 4, "order_audit": 4, "sales": 6, "articles": 3, "docs": 3,
	} {
		var got int
		if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&got); err != nil || got != want {
			t.Errorf("%s count = %d, want %d, err = %v", table, got, want, err)
		}
	}
}

func TestSeedSampleDataRollsBackOnConflict(t *testing.T) {
	db := openMemDB(t)
	if _, err := db.Exec("CREATE TABLE sales (original INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO sales VALUES (42)"); err != nil {
		t.Fatal(err)
	}
	if err := seedSampleData(newExecutor(db, false, true, "table")); err == nil {
		t.Fatal("expected a conflict with the existing sales table")
	}
	var value int
	if err := db.QueryRow("SELECT original FROM sales").Scan(&value); err != nil || value != 42 {
		t.Fatalf("existing row = %d, err = %v", value, err)
	}
	if _, err := db.Exec("CREATE TABLE users (original INT)"); err != nil {
		t.Fatalf("sample schema survived rollback: %v", err)
	}
}

func TestFeatureTour(t *testing.T) {
	db := openMemDB(t)
	exec := newExecutor(db, false, true, "table")
	if err := seedSampleData(exec); err != nil {
		t.Fatal(err)
	}
	if err := runFeatureTour(exec); err != nil {
		t.Fatal(err)
	}
	var event string
	if err := db.QueryRow("SELECT event FROM order_audit WHERE order_id = 105").Scan(&event); err != nil || event != "created" {
		t.Fatalf("tour order event = %q, err = %v", event, err)
	}
}

func TestRunScript(t *testing.T) {
	db := openMemDB(t)
	exec := newExecutor(db, false, true, "table")

	script := `/* Setup; comment */ CREATE TABLE t (x INT); CREATE TABLE audit (event TEXT);
CREATE TRIGGER log_insert AFTER INSERT ON t FOR EACH ROW BEGIN
    INSERT INTO audit VALUES ('created; ok');
END;
INSERT INTO t VALUES (42); -- read the audit entry next
SELECT x FROM t`

	if err := runScript(exec, strings.NewReader(script), "<test>"); err != nil {
		t.Fatalf("runScript: %v", err)
	}

	rows, err := db.Query("SELECT x FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	var x int
	if !rows.Next() {
		t.Fatal("expected a row")
	}
	if err := rows.Scan(&x); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if x != 42 {
		t.Fatalf("expected x=42, got %d", x)
	}
	var event string
	if err := db.QueryRow("SELECT event FROM audit").Scan(&event); err != nil || event != "created; ok" {
		t.Fatalf("audit event = %q, error = %v", event, err)
	}
}

func TestRunScriptFile(t *testing.T) {
	db := openMemDB(t)
	exec := newExecutor(db, false, true, "table")

	f, err := os.CreateTemp(t.TempDir(), "*.sql")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.WriteString("CREATE TABLE temp_test (id INT);\nINSERT INTO temp_test VALUES (7);\n")
	f.Close()

	if err := runScriptFile(exec, f.Name()); err != nil {
		t.Fatalf("runScriptFile: %v", err)
	}

	rows, err := db.Query("SELECT id FROM temp_test")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("expected a row")
	}
}

func TestPrintRows(t *testing.T) {
	db := openMemDB(t)
	if _, err := db.Exec("CREATE TABLE pr_test (a TEXT, b INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO pr_test VALUES ('hello', 1)"); err != nil {
		t.Fatal(err)
	}

	rows, err := db.Query("SELECT a, b FROM pr_test")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	cols, _ := rows.Columns()
	var buf bytes.Buffer
	printRows(&buf, rows, cols)

	out := buf.String()
	if !strings.Contains(out, "hello") {
		t.Errorf("expected 'hello' in output, got:\n%s", out)
	}
	if !strings.Contains(out, "1 row(s)") {
		t.Errorf("expected row count in output, got:\n%s", out)
	}
}

func TestExecutorTimer(t *testing.T) {
	db := openMemDB(t)
	exec := newExecutor(db, true, false, "table")
	if err := exec.run("CREATE TABLE timer_test (x INT)"); err != nil {
		t.Fatalf("run: %v", err)
	}
	// Timer flag must not cause a crash; just verify no error.
}

func TestPadRight(t *testing.T) {
	tests := []struct {
		s    string
		w    int
		want string
	}{
		{"hi", 5, "hi   "},
		{"hello", 3, "hello"},
		{"", 2, "  "},
	}
	for _, tc := range tests {
		if got := padRight(tc.s, tc.w); got != tc.want {
			t.Errorf("padRight(%q,%d)=%q want %q", tc.s, tc.w, got, tc.want)
		}
	}
}

// ---- Tests for new features ----

func TestOutputCSV(t *testing.T) {
	db := openMemDB(t)
	if _, err := db.Exec("CREATE TABLE csv_test (a TEXT, b INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO csv_test VALUES ('hello, world', 42), (NULL, 43)"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query("SELECT a, b FROM csv_test ORDER BY b")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := printRowsCSV(&buf, rows, cols); err != nil {
		t.Fatal(err)
	}
	if got, want := buf.String(), "a,b\n\"hello, world\",42\n,43\n"; got != want {
		t.Fatalf("CSV = %q, want %q", got, want)
	}
}

func TestOutputJSON(t *testing.T) {
	db := openMemDB(t)
	exec := newExecutor(db, false, true, "json")
	if _, err := db.Exec("CREATE TABLE json_test (name TEXT, val INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO json_test VALUES ('Alice', 10)"); err != nil {
		t.Fatal(err)
	}
	// JSON output should not panic
	if err := exec.run("SELECT name, val FROM json_test"); err != nil {
		t.Fatalf("run json: %v", err)
	}
}

func TestPrintRowsJSON(t *testing.T) {
	db := openMemDB(t)
	if _, err := db.Exec("CREATE TABLE jtest (x TEXT, y INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO jtest VALUES ('foo', 99)"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query("SELECT x, y FROM jtest")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var buf bytes.Buffer
	printRowsJSON(&buf, rows, cols)
	var result []map[string]any
	if err := json.Unmarshal(buf.Bytes(), &result); err != nil {
		t.Fatalf("invalid JSON: %v\nOutput: %s", err, buf.String())
	}
	if len(result) != 1 {
		t.Fatalf("expected 1 row, got %d", len(result))
	}
}

func TestPrintRowsNDJSON(t *testing.T) {
	db := openMemDB(t)
	if _, err := db.Exec("CREATE TABLE ndjson_test (x TEXT, y INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO ndjson_test VALUES ('foo', 99)"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query("SELECT x, y FROM ndjson_test")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var buf bytes.Buffer
	printRowsNDJSON(&buf, rows, cols)
	var result map[string]any
	if err := json.Unmarshal(buf.Bytes(), &result); err != nil {
		t.Fatalf("invalid NDJSON: %v\nOutput: %s", err, buf.String())
	}
	if result["x"] != "foo" {
		t.Fatalf("NDJSON x = %#v, want foo", result["x"])
	}
}

func TestImportCSV(t *testing.T) {
	db := openMemDB(t)
	dir := t.TempDir()
	csvFile := filepath.Join(dir, "test.csv")
	os.WriteFile(csvFile, []byte("name,age\nAlice,30\nBob,25\n"), 0644)

	if err := importFile(db, csvFile, "people"); err != nil {
		t.Fatalf("importFile CSV: %v", err)
	}

	rows, err := db.Query("SELECT COUNT(*) FROM people")
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	defer rows.Close()
	var cnt int
	rows.Next()
	rows.Scan(&cnt)
	if cnt != 2 {
		t.Fatalf("expected 2 rows, got %d", cnt)
	}
}

func TestImportJSON(t *testing.T) {
	db := openMemDB(t)
	dir := t.TempDir()
	jsonFile := filepath.Join(dir, "test.json")
	os.WriteFile(jsonFile, []byte(`[{"x":"hello","y":1},{"x":"world","y":2}]`), 0644)

	if err := importFile(db, jsonFile, "jdata"); err != nil {
		t.Fatalf("importFile JSON: %v", err)
	}

	rows, err := db.Query("SELECT COUNT(*) FROM jdata")
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	defer rows.Close()
	var cnt int
	rows.Next()
	rows.Scan(&cnt)
	if cnt != 2 {
		t.Fatalf("expected 2 rows, got %d", cnt)
	}
}

func TestDumpTable(t *testing.T) {
	db := openMemDB(t)
	if _, err := db.Exec("CREATE TABLE dump_test (id INT, name TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO dump_test VALUES (1, 'Alice')"); err != nil {
		t.Fatal(err)
	}
	// dumpTable should not panic
	dumpTable(db, "dump_test")
}

func TestSanitizeIdent(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"Name", "name"},
		{"First Name", "first_name"},
		{"123col", "_123col"},
		{"a-b.c", "a_b_c"},
		{"", "col"},
	}
	for _, tc := range tests {
		got := sanitizeIdent(tc.in)
		if got != tc.want {
			t.Errorf("sanitizeIdent(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestPrintTableCount(t *testing.T) {
	db := openMemDB(t)
	if _, err := db.Exec("CREATE TABLE cnt_test (x INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO cnt_test VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO cnt_test VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	// Must not panic
	printTableCount(db, "cnt_test")
}
