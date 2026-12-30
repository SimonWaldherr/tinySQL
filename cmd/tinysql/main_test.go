package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	tsql "github.com/SimonWaldherr/tinySQL"
)

func TestBuildTinysql(t *testing.T) {
	// Generous on purpose. This shells out to the real toolchain, the link step
	// is not cached, and "go test ./..." runs several of these concurrently, so a
	// tight budget fails on a busy machine while the build itself is fine. The
	// bound is here to catch a hung toolchain, not to police build speed.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	// Windows will not execute a file without an executable extension, and a
	// fixed name under os.TempDir() collides when two runs overlap. t.TempDir
	// is per-test and is cleaned up for us.
	name := "tiny_tinysql_bin"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	out := filepath.Join(t.TempDir(), name)
	cmd := exec.CommandContext(ctx, "go", "build", "-o", out, ".")
	cmd.Env = os.Environ()
	if outp, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, string(outp))
	}
	for _, arg := range []string{"-version", "--version", "version"} {
		version, err := exec.Command(out, arg).Output()
		if err != nil {
			t.Fatalf("tinysql %s failed: %v", arg, err)
		}
		if got, want := string(version), "tinySQL "+versionString()+"\n"; got != want {
			t.Fatalf("tinysql %s = %q, want %q", arg, got, want)
		}
	}
	for _, args := range [][]string{
		{"--profile", "-mode", "json", ":memory:", "SELECT 1 AS n"},
		{"query", "-profile", "-mode", "json", ":memory:", "SELECT 1 AS n"},
	} {
		command := exec.Command(out, args...)
		var diagnostics bytes.Buffer
		command.Stderr = &diagnostics
		output, err := command.Output()
		if err != nil || !json.Valid(output) || !strings.Contains(diagnostics.String(), "Statement 1 completed") {
			t.Fatalf("tinysql %v: stdout=%q stderr=%q err=%v", args, output, diagnostics.String(), err)
		}
	}
}

func TestShellAndReplSubcommandsRouteToMainCLI(t *testing.T) {
	for _, name := range []string{"shell", "repl"} {
		handled, err := tryUtilityCommand(name, []string{"-batch"})
		if !handled {
			t.Fatalf("%s was not handled as an integrated shell command", name)
		}
		if err == nil || !strings.Contains(err.Error(), "batch mode requested") {
			t.Fatalf("%s returned %v, want batch-mode error from runCLI", name, err)
		}
	}
}

type continuationPromptWriter chan struct{}

func (w continuationPromptWriter) Write(p []byte) (int, error) {
	if string(p) == "   ...> " {
		select {
		case w <- struct{}{}:
		default:
		}
	}
	return len(p), nil
}

func TestReplTerminationSavesCommittedDataWithIncompleteInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "repl.gob")
	db, err := tsql.OpenDB(tsql.StorageConfig{Mode: tsql.ModeMemory, Path: path})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	input, writeInput := io.Pipe()
	defer input.Close()
	defer writeInput.Close()
	prompt := make(continuationPromptWriter, 1)
	r := NewRepl(db, &Config{Tenant: "default", Mode: ModeList}, "", prompt)
	done := make(chan error, 1)
	go func() {
		err := r.run(ctx, input, nil)
		done <- errors.Join(err, db.Close())
	}()
	go func() {
		_, _ = io.WriteString(writeInput, "CREATE TABLE items (id INT);\nINSERT INTO items VALUES (7);\nSELECT\n")
	}()

	timeout := time.After(10 * time.Second)
	select {
	case <-prompt:
	case err := <-done:
		t.Fatalf("REPL stopped before the continuation prompt: %v", err)
	case <-timeout:
		t.Fatal("REPL did not reach the continuation prompt")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-timeout:
		t.Fatal("termination left the REPL waiting on incomplete input")
	}
	reopened, err := tsql.OpenDB(tsql.StorageConfig{Mode: tsql.ModeMemory, Path: path, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	table, err := reopened.Get("default", "items")
	if err != nil || len(table.Rows) != 1 || table.Rows[0][0] != 7 {
		t.Fatalf("saved items: %+v, error: %v", table, err)
	}
}

func setupTestDB(t *testing.T) *tsql.DB {
	t.Helper()
	db := tsql.NewDB()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE users (id INT, name TEXT, email TEXT)",
		"INSERT INTO users (id, name, email) VALUES (1, 'Alice', 'alice@test.com')",
		"INSERT INTO users (id, name, email) VALUES (2, 'Bob', NULL)",
		"CREATE TABLE orders (id INT, user_id INT, amount FLOAT)",
		"INSERT INTO orders (id, user_id, amount) VALUES (101, 1, 99.5)",
	} {
		stmt, err := tsql.ParseSQL(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		if _, err := tsql.Execute(ctx, db, "default", stmt); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}
	return db
}

func TestCountTables(t *testing.T) {
	db := setupTestDB(t)
	var buf bytes.Buffer
	if err := countTables(context.Background(), &buf, db, "default", nil); err != nil {
		t.Fatalf("countTables: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "users") {
		t.Errorf("expected 'users' in output, got:\n%s", out)
	}
	if !strings.Contains(out, "orders") {
		t.Errorf("expected 'orders' in output, got:\n%s", out)
	}
	if !strings.Contains(out, "TOTAL") {
		t.Errorf("expected 'TOTAL' in output, got:\n%s", out)
	}
}

func TestCountTables_Filtered(t *testing.T) {
	db := setupTestDB(t)
	var buf bytes.Buffer
	if err := countTables(context.Background(), &buf, db, "default", []string{"users"}); err != nil {
		t.Fatalf("countTables: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "users") {
		t.Errorf("expected 'users' in output, got:\n%s", out)
	}
	if strings.Contains(out, "orders") {
		t.Errorf("did not expect 'orders' in filtered output, got:\n%s", out)
	}
}

func TestShowStats(t *testing.T) {
	db := setupTestDB(t)
	var buf bytes.Buffer
	if err := showStats(&buf, db, "default"); err != nil {
		t.Fatalf("showStats: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "Tables:       2\n") || !strings.Contains(out, "Total rows:   3\n") || strings.Contains(out, "I/O profile:") {
		t.Errorf("unexpected memory database stats:\n%s", out)
	}
}

func TestPagedStatsUseCatalog(t *testing.T) {
	path := t.TempDir()
	db, _, err := openDatabaseWithOptions(path, cliStorageOptions{Mode: "paged_index"})
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		"CREATE TABLE readings (id INT, value TEXT)",
		"INSERT INTO readings VALUES (1, 'one'), (2, 'two')",
		"CREATE TABLE empty_data (id INT)",
	} {
		if _, err := tsql.ExecSQL(t.Context(), db, "default", query); err != nil {
			db.Close()
			t.Fatalf("%s: %v", query, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	for _, profile := range []tsql.IOProfile{tsql.IOProfileAuto, tsql.IOProfileDefault, tsql.IOProfileHDD} {
		t.Run(fmt.Sprintf("profile=%q", profile), func(t *testing.T) {
			db, _, err := openDatabaseWithOptions(path, cliStorageOptions{
				Mode: "paged_index", ReadOnly: true, MemoryLimit: 64 << 10, IOProfile: profile,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var out bytes.Buffer
			repl := NewRepl(db, &Config{Tenant: "default"}, "", &out)
			if err := repl.run(t.Context(), strings.NewReader(".stats\n.quit\n"), nil); err != nil {
				t.Fatal(err)
			}
			stats := db.BackendStats()
			if stats.LoadCount != 0 || stats.PinnedPages != 0 {
				t.Fatalf(".stats loaded a table or retained pages: %+v", stats)
			}
			if stats.IOProfile == tsql.IOProfileAuto || (profile != tsql.IOProfileAuto && stats.IOProfile != profile) {
				t.Fatalf("effective profile %q for setting %q", stats.IOProfile, profile)
			}
			for _, line := range []string{"Connected to: " + path, "Tables:       2", "Columns:      3", "Total rows:   2", "I/O profile:  " + string(stats.IOProfile)} {
				if !strings.Contains(out.String(), line+"\n") {
					t.Errorf("missing %q in .stats:\n%s", line, out.String())
				}
			}
		})
	}
}

func TestDumpTables(t *testing.T) {
	db := setupTestDB(t)
	var buf bytes.Buffer
	if err := dumpTables(context.Background(), &buf, db, "default", nil); err != nil {
		t.Fatalf("dumpTables: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "CREATE TABLE") {
		t.Errorf("expected 'CREATE TABLE' in dump, got:\n%s", out)
	}
	if !strings.Contains(out, "INSERT INTO") {
		t.Errorf("expected 'INSERT INTO' in dump, got:\n%s", out)
	}
}

func TestDumpTables_Filtered(t *testing.T) {
	db := setupTestDB(t)
	var buf bytes.Buffer
	if err := dumpTables(context.Background(), &buf, db, "default", []string{"orders"}); err != nil {
		t.Fatalf("dumpTables: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "orders") {
		t.Errorf("expected 'orders' in dump, got:\n%s", out)
	}
	// Users should NOT be dumped
	if strings.Contains(out, "CREATE TABLE users") {
		t.Errorf("did not expect users in filtered dump, got:\n%s", out)
	}
}

func TestImportFileCmd_CSV(t *testing.T) {
	db := tsql.NewDB()
	dir := t.TempDir()
	csvFile := filepath.Join(dir, "test.csv")
	os.WriteFile(csvFile, []byte("name,age\nAlice,30\nBob,25\n"), 0644)

	var buf bytes.Buffer
	if err := importFileCmd(context.Background(), db, "default", []string{csvFile, "people"}, &buf); err != nil {
		t.Fatalf("importFileCmd: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "Imported") {
		t.Errorf("expected import confirmation, got:\n%s", out)
	}

	// Verify data was imported
	ctx := context.Background()
	stmt, _ := tsql.ParseSQL("SELECT COUNT(*) AS cnt FROM people")
	rs, err := tsql.Execute(ctx, db, "default", stmt)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if rs == nil || len(rs.Rows) == 0 {
		t.Fatal("expected count result")
	}
}

func TestImportFileCmd_JSON(t *testing.T) {
	db := tsql.NewDB()
	dir := t.TempDir()
	jsonFile := filepath.Join(dir, "items.json")
	os.WriteFile(jsonFile, []byte(`[{"x":"hello"},{"x":"world"}]`), 0644)

	var buf bytes.Buffer
	if err := importFileCmd(context.Background(), db, "default", []string{jsonFile, "items"}, &buf); err != nil {
		t.Fatalf("importFileCmd: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "Imported") {
		t.Errorf("expected import confirmation, got:\n%s", out)
	}
}

func TestImportFileCmd_AutoTableName(t *testing.T) {
	db := tsql.NewDB()
	dir := t.TempDir()
	csvFile := filepath.Join(dir, "products.csv")
	os.WriteFile(csvFile, []byte("name,price\nWidget,9.99\n"), 0644)

	var buf bytes.Buffer
	// Don't pass table name — should default to "products" from filename
	if err := importFileCmd(context.Background(), db, "default", []string{csvFile}, &buf); err != nil {
		t.Fatalf("importFileCmd: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "products") {
		t.Errorf("expected auto-detected table name 'products', got:\n%s", out)
	}
}

func TestExecute_Select(t *testing.T) {
	db := setupTestDB(t)
	cfg := &Config{Tenant: "default", Mode: ModeColumn, Header: true}
	var buf bytes.Buffer
	_, err := execute(context.Background(), db, cfg, "SELECT name FROM users ORDER BY name", &buf)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "Alice") {
		t.Errorf("expected 'Alice' in output, got:\n%s", out)
	}
}

func TestExecute_Timer(t *testing.T) {
	db := setupTestDB(t)
	cfg := &Config{Tenant: "default", Mode: ModeColumn, Header: true, Timer: true}
	var buf bytes.Buffer
	_, err := execute(context.Background(), db, cfg, "SELECT 1 AS x", &buf)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "Run Time:") {
		t.Errorf("expected 'Run Time:' in timer output, got:\n%s", out)
	}
}

func TestExecuteProfileKeepsJSONCleanAndExecutesEachStatementOnce(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { db.Close() })
	var output, diagnostics bytes.Buffer
	cfg := &Config{Tenant: "default", Mode: ModeJSON, Profile: true, diagnostics: &diagnostics}
	dirty, err := execute(t.Context(), db, cfg, "INSERT INTO users VALUES (3, 'Carol', NULL); SELECT COUNT(*) AS n FROM users", &output)
	if err != nil || !dirty {
		t.Fatalf("execute with profile: dirty=%t, err=%v", dirty, err)
	}
	var rows []map[string]int
	if err := json.Unmarshal(output.Bytes(), &rows); err != nil || len(rows) != 1 || rows[0]["n"] != 3 {
		t.Fatalf("profiled query: stdout=%q, err=%v", output.String(), err)
	}
	for _, expected := range []string{"Statement 1 completed", "Statement 2 completed", "parse ", "execute ", "output ", "Total", "Self", "SELECT"} {
		if !strings.Contains(diagnostics.String(), expected) {
			t.Errorf("missing %q in profile:\n%s", expected, diagnostics.String())
		}
	}
}

func TestExecuteProfileReportsFailures(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { db.Close() })
	for _, query := range []string{"SELECT )", "SELECT name FROM missing"} {
		var output, diagnostics bytes.Buffer
		cfg := &Config{Tenant: "default", Mode: ModeJSON, Profile: true, diagnostics: &diagnostics}
		dirty, err := execute(t.Context(), db, cfg, query, &output)
		if err == nil || dirty || output.Len() != 0 || !strings.Contains(diagnostics.String(), "Statement 1 failed") {
			t.Fatalf("%q: dirty=%t, stdout=%q, diagnostics=%q, err=%v", query, dirty, output.String(), diagnostics.String(), err)
		}
	}
}

func TestExecuteProfileReportsListOutputFailure(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { db.Close() })
	output, err := os.Create(filepath.Join(t.TempDir(), "result.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if err := output.Close(); err != nil {
		t.Fatal(err)
	}
	var diagnostics bytes.Buffer
	cfg := &Config{Tenant: "default", Mode: ModeList, Profile: true, diagnostics: &diagnostics}
	_, err = execute(t.Context(), db, cfg, "SELECT id FROM users", output)
	if !errors.Is(err, os.ErrClosed) || !strings.Contains(diagnostics.String(), "Statement 1 failed") {
		t.Fatalf("closed result file: diagnostics=%q, err=%v", diagnostics.String(), err)
	}
}

func TestExecute_MultiStatement(t *testing.T) {
	db := tsql.NewDB()
	cfg := &Config{Tenant: "default", Mode: ModeColumn, Header: true}
	var buf bytes.Buffer
	_, err := execute(context.Background(), db, cfg,
		"CREATE TABLE ms (x INT); INSERT INTO ms (x) VALUES (42)", &buf)
	if err != nil {
		t.Fatalf("execute multi: %v", err)
	}
	// Verify the table exists
	stmt, _ := tsql.ParseSQL("SELECT x FROM ms")
	rs, err := tsql.Execute(context.Background(), db, "default", stmt)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if rs == nil || len(rs.Rows) == 0 {
		t.Fatal("expected a row")
	}
}

func TestExecuteStreamsCSVAndJSONLines(t *testing.T) {
	db := setupTestDB(t)

	t.Run("csv", func(t *testing.T) {
		cfg := &Config{Tenant: "default", Mode: ModeCSV, Header: true}
		var out bytes.Buffer
		if _, err := execute(context.Background(), db, cfg, "SELECT id, name FROM users", &out); err != nil {
			t.Fatalf("execute CSV: %v", err)
		}
		if got, want := out.String(), "id,name\n1,Alice\n2,Bob\n"; got != want {
			t.Fatalf("CSV output = %q, want %q", got, want)
		}
	})

	for _, mode := range []OutputMode{ModeJSONL, ModeNDJSON} {
		t.Run(string(mode), func(t *testing.T) {
			cfg := &Config{Tenant: "default", Mode: mode}
			var out bytes.Buffer
			if _, err := execute(context.Background(), db, cfg, "SELECT id, name FROM users", &out); err != nil {
				t.Fatalf("execute %s: %v", mode, err)
			}
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			if len(lines) != 2 {
				t.Fatalf("%s output has %d lines, want 2: %q", mode, len(lines), out.String())
			}
			var first map[string]any
			if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
				t.Fatalf("first JSON line: %v", err)
			}
			if first["name"] != "Alice" {
				t.Fatalf("first JSON line = %#v, want Alice", first)
			}
		})
	}

	t.Run("json-array", func(t *testing.T) {
		cfg := &Config{Tenant: "default", Mode: ModeJSON}
		var out bytes.Buffer
		if _, err := execute(context.Background(), db, cfg, "SELECT id, name FROM users", &out); err != nil {
			t.Fatalf("execute JSON: %v", err)
		}
		var rows []map[string]any
		if err := json.Unmarshal(out.Bytes(), &rows); err != nil {
			t.Fatalf("streamed JSON is invalid: %v\n%s", err, out.String())
		}
		if len(rows) != 2 || rows[1]["name"] != "Bob" {
			t.Fatalf("JSON rows = %#v", rows)
		}
	})
}

func TestStreamExportHandlesBlobThenNull(t *testing.T) {
	db := tsql.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	if _, err := tsql.ExecScript(t.Context(), db, "default", `
CREATE TABLE payloads (body BLOB);
INSERT INTO payloads VALUES (X'00FF'), (NULL);`); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		mode OutputMode
		want string
	}{
		{ModeCSV, "body\nbase64:AP8=\n\n"},
		{ModeNDJSON, "{\"body\":{\"$tinysql\":\"blob\",\"base64\":\"AP8=\"}}\n{\"body\":null}\n"},
	} {
		var out bytes.Buffer
		cfg := &Config{Tenant: "default", Mode: test.mode, Header: true}
		if _, err := execute(t.Context(), db, cfg, "SELECT body FROM payloads", &out); err != nil {
			t.Fatal(err)
		}
		if got := out.String(); got != test.want {
			t.Fatalf("%s output = %q, want %q", test.mode, got, test.want)
		}
	}
}

// blockingFirstWrite proves that CSV output reaches its first record while the
// direct ResultStream is still live. Its source table is pinned by identity,
// so a concurrent writer may finish through copy-on-write without changing the
// rows the slow CSV writer will subsequently receive.
type blockingFirstWrite struct {
	bytes.Buffer
	first       chan struct{}
	release     chan struct{}
	once        sync.Once
	releaseOnce sync.Once
}

func newBlockingFirstWrite() *blockingFirstWrite {
	return &blockingFirstWrite{first: make(chan struct{}), release: make(chan struct{})}
}

func (w *blockingFirstWrite) Write(p []byte) (int, error) {
	w.once.Do(func() {
		close(w.first)
		<-w.release
	})
	return w.Buffer.Write(p)
}

func (w *blockingFirstWrite) unblock() {
	w.releaseOnce.Do(func() { close(w.release) })
}

func TestExecuteCSVStreamsFirstRowBeforeQueryCompletes(t *testing.T) {
	db := tsql.NewDB()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE stream_probe (id INT)",
	} {
		stmt, err := tsql.ParseSQL(sql)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tsql.Execute(ctx, db, "default", stmt); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 256; i++ {
		stmt, err := tsql.ParseSQL(fmt.Sprintf("INSERT INTO stream_probe VALUES (%d)", i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tsql.Execute(ctx, db, "default", stmt); err != nil {
			t.Fatal(err)
		}
	}

	w := newBlockingFirstWrite()
	defer w.unblock()
	execDone := make(chan error, 1)
	go func() {
		_, err := execute(context.Background(), db, &Config{Tenant: "default", Mode: ModeCSV, Header: false}, "SELECT id FROM stream_probe", w)
		execDone <- err
	}()
	select {
	case <-w.first:
	case <-time.After(2 * time.Second):
		t.Fatal("first CSV result was not written")
	}

	mutationDone := make(chan error, 1)
	go func() {
		stmt, err := tsql.ParseSQL("INSERT INTO stream_probe VALUES (999)")
		if err == nil {
			_, err = tsql.Execute(context.Background(), db, "default", stmt)
		}
		mutationDone <- err
	}()
	select {
	case err := <-mutationDone:
		if err != nil {
			t.Fatalf("mutation while streamed writer is blocked: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("mutation remained blocked behind a slow streamed CSV writer")
	}

	w.unblock()
	if err := <-execDone; err != nil {
		t.Fatalf("streamed execute: %v", err)
	}
	rows := strings.Split(strings.TrimSpace(w.String()), "\n")
	if len(rows) != 256 {
		t.Fatalf("CSV rows = %d, want original snapshot of 256", len(rows))
	}
	for _, row := range rows {
		if row == "999" {
			t.Fatalf("CSV stream included concurrent row: %q", w.String())
		}
	}
}

type cancelAfterFirstWrite struct {
	bytes.Buffer
	cancel context.CancelFunc
	once   sync.Once
}

func (w *cancelAfterFirstWrite) Write(p []byte) (int, error) {
	n, err := w.Buffer.Write(p)
	w.once.Do(w.cancel)
	return n, err
}

var errBenchmarkFirstWrite = errors.New("stop after first emitted row")

type stopAfterFirstWrite struct{}

func (stopAfterFirstWrite) Write([]byte) (int, error) { return 0, errBenchmarkFirstWrite }

// BenchmarkCLIStreamFirstRow measures parse, planning, stream startup and
// the first list-mode write through the CLI's actual execution path. List mode
// has no header, so the failed write occurs only when the first result row is
// ready; execute closes the producer before returning the sentinel error.
func BenchmarkCLIStreamFirstRow(b *testing.B) {
	db := tsql.NewDB()
	ctx := context.Background()
	if _, err := tsql.Execute(ctx, db, "default", tsql.MustParseSQL("CREATE TABLE cli_bench_rows (id INT)")); err != nil {
		b.Fatal(err)
	}
	table, err := db.Get("default", "cli_bench_rows")
	if err != nil {
		b.Fatal(err)
	}
	table.Rows = make([][]any, 20000)
	for i := range table.Rows {
		table.Rows[i] = []any{i}
	}
	table.Version++
	cfg := &Config{Tenant: "default", Mode: ModeList}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := execute(ctx, db, cfg, "SELECT id FROM cli_bench_rows", stopAfterFirstWrite{})
		if !errors.Is(err, errBenchmarkFirstWrite) {
			b.Fatalf("execute = %v, want first-write sentinel", err)
		}
	}
}

func BenchmarkCLIScriptEarlyError(b *testing.B) {
	db := tsql.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	cfg := &Config{Tenant: "default", Mode: ModeCSV}
	script := "SELECT FROM;\n" + strings.Repeat("SELECT X'41424344' AS data;\n", 2048)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := execute(b.Context(), db, cfg, script, io.Discard); err == nil {
			b.Fatal("invalid first statement succeeded")
		}
	}
}

func BenchmarkCLIResultExport(b *testing.B) {
	db := tsql.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	if _, err := tsql.ExecSQL(b.Context(), db, "default", "CREATE TABLE bench_export (id INT, label TEXT, active BOOL)"); err != nil {
		b.Fatal(err)
	}
	table, err := db.Get("default", "bench_export")
	if err != nil {
		b.Fatal(err)
	}
	table.Rows = make([][]any, 10_000)
	for i := range table.Rows {
		table.Rows[i] = []any{i, "comma, inside", i%2 == 0}
	}
	table.Version++
	for _, mode := range []OutputMode{ModeCSV, ModeNDJSON} {
		b.Run(string(mode), func(b *testing.B) {
			cfg := &Config{Tenant: "default", Mode: mode, Header: true}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := execute(b.Context(), db, cfg, "SELECT id, label, active FROM bench_export", io.Discard); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkCLIBatchSnapshot(b *testing.B) {
	path := filepath.Join(b.TempDir(), "new.gob")
	script := "CREATE TABLE bench_snapshot (value TEXT); INSERT INTO bench_snapshot VALUES " +
		strings.Repeat("('sample row'),", 9_999) + "('last row');"
	b.ReportAllocs()
	for b.Loop() {
		if err := runCLI([]string{path, script}); err != nil {
			b.Fatal(err)
		}
		if err := os.Remove(path); err != nil {
			b.Fatal(err)
		}
	}
}

func TestExecuteStreamingHonorsContextCancellation(t *testing.T) {
	db := tsql.NewDB()
	ctx := context.Background()
	for _, sql := range []string{"CREATE TABLE cancel_probe (id INT)"} {
		stmt, err := tsql.ParseSQL(sql)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tsql.Execute(ctx, db, "default", stmt); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 512; i++ {
		stmt, err := tsql.ParseSQL(fmt.Sprintf("INSERT INTO cancel_probe VALUES (%d)", i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tsql.Execute(ctx, db, "default", stmt); err != nil {
			t.Fatal(err)
		}
	}

	queryCtx, cancel := context.WithCancel(context.Background())
	w := &cancelAfterFirstWrite{cancel: cancel}
	_, err := execute(queryCtx, db, &Config{Tenant: "default", Mode: ModeJSONL}, "SELECT id FROM cancel_probe", w)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("streamed execute error = %v, want context.Canceled", err)
	}

	writeCtx, writeCancel := context.WithTimeout(context.Background(), time.Second)
	defer writeCancel()
	stmt, err := tsql.ParseSQL("INSERT INTO cancel_probe VALUES (999)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tsql.Execute(writeCtx, db, "default", stmt); err != nil {
		t.Fatalf("stream cancellation did not release database lock: %v", err)
	}
}

func TestStorageIOProfile(t *testing.T) {
	parse := func(args ...string) (cliStorageOptions, error) {
		t.Helper()
		fs := flag.NewFlagSet("storage", flag.ContinueOnError)
		flags := addStorageFlags(fs)
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		return flags.options()
	}
	for _, tc := range []struct {
		args []string
		want tsql.IOProfile
	}{
		{[]string{"-storage", "paged_index"}, tsql.IOProfileAuto},
		{[]string{"-storage", "paged_index", "-io-profile", "auto"}, tsql.IOProfileAuto},
		{[]string{"-storage", "paged_index", "-io-profile", "default"}, tsql.IOProfileDefault},
	} {
		if opts, err := parse(tc.args...); err != nil || opts.IOProfile != tc.want {
			t.Errorf("%v profile = %q, err = %v, want %q", tc.args, opts.IOProfile, err, tc.want)
		}
	}
	for _, args := range [][]string{
		{"-io-profile", "hdd"},
		{"-storage", "disk", "-io-profile", "ssd"},
		{"-storage", "paged_index", "-io-profile", "unknown"},
	} {
		if _, err := parse(args...); err == nil || !strings.Contains(err.Error(), "-io-profile") {
			t.Errorf("%v error = %v", args, err)
		}
	}
	opts, err := parse("-storage", "page_index", "-io-profile", "NVMe", "-memory-limit", "2MiB")
	if err != nil {
		t.Fatal(err)
	}
	db, _, err := openDatabaseWithOptions(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if cfg := db.Config(); cfg.IOProfile != tsql.IOProfileNVMe || cfg.MaxMemoryBytes != 2<<20 {
		t.Fatalf("unexpected paged storage options: %+v", cfg)
	}
}

func TestStorageFlagsAndOpenDatabase(t *testing.T) {
	fs := flag.NewFlagSet("storage", flag.ContinueOnError)
	flags := addStorageFlags(fs)
	if err := fs.Parse([]string{"-storage", "hybrid", "-memory-limit", "2MiB", "-read-only", "-wal-sync", "normal", "-sync-on-mutate", "-compress"}); err != nil {
		t.Fatal(err)
	}
	opts, err := flags.options()
	if err != nil {
		t.Fatal(err)
	}
	if opts.Mode != "hybrid" || opts.MemoryLimit != 2<<20 || !opts.ReadOnly || opts.WALSync != tsql.WALSyncNormal || !opts.SyncOnMutate || !opts.CompressFiles {
		t.Fatalf("storage options = %#v", opts)
	}

	dir := filepath.Join(t.TempDir(), "disk-db")
	db, savePath, err := openDatabaseWithOptions(dir, cliStorageOptions{Mode: "disk", WALSync: tsql.WALSyncFull})
	if err != nil {
		t.Fatalf("open disk backend: %v", err)
	}
	if savePath != "" {
		t.Fatalf("disk backend save path = %q, want managed storage", savePath)
	}
	if got := db.StorageMode(); got != tsql.ModeDisk {
		t.Fatalf("storage mode = %s, want disk", got)
	}
	stmt, err := tsql.ParseSQL("CREATE TABLE persisted (id INT)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tsql.Execute(context.Background(), db, "default", stmt); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close disk backend: %v", err)
	}

	reopened, _, err := openDatabaseWithOptions(dir, cliStorageOptions{Mode: "disk", WALSync: tsql.WALSyncFull, ReadOnly: true})
	if err != nil {
		t.Fatalf("reopen disk backend read-only: %v", err)
	}
	defer reopened.Close()
	if !reopened.TableExists("default", "persisted") {
		t.Fatal("persisted table missing after reopening disk backend")
	}
}

func TestExecuteStopsAfterScriptError(t *testing.T) {
	db := tsql.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	var out bytes.Buffer
	cfg := &Config{Tenant: "default", Mode: ModeCSV, Header: true}
	dirty, err := execute(t.Context(), db, cfg, `
CREATE TABLE notes (body TEXT); -- don't split this comment
INSERT INTO notes VALUES ('a;b')
GO -- batch separator
SELECT body FROM notes;
SELECT * FROM missing;
INSERT INTO notes VALUES ('unreached');`, &out)
	if !dirty || err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("execute returned dirty=%t, err=%v", dirty, err)
	}
	if got, want := out.String(), "body\na;b\n"; got != want {
		t.Fatalf("script output = %q, want %q", got, want)
	}
	result, err := tsql.ExecSQL(t.Context(), db, "default", "SELECT body FROM notes")
	if err != nil || len(result.Rows) != 1 || result.Rows[0]["body"] != "a;b" {
		t.Fatalf("rows after script error = %#v, err=%v", result, err)
	}
}

func TestLegacySnapshotReopenAcrossCLICommands(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.gob")
	if err := runCLI([]string{path, "CREATE TABLE events (id INT PRIMARY KEY)"}); err != nil {
		t.Fatal(err)
	}

	// Leave one committed row in the WAL before reopening the snapshot.
	db, _, err := openDatabase(path)
	if err != nil {
		t.Fatal(err)
	}
	_, insertErr := tsql.ExecSQL(t.Context(), db, "default", "INSERT INTO events VALUES (1)")
	if err := errors.Join(insertErr, db.Close()); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path + ".wal"); err != nil || info.Size() == 0 {
		t.Fatalf("expected a pending WAL, stat returned %v, %v", info, err)
	}

	if err := runCLI([]string{path, "INSERT INTO events VALUES (2)"}); err != nil {
		t.Fatal(err)
	}
	if err := runQueryUtil([]string{path, "INSERT INTO events VALUES (3)"}); err != nil {
		t.Fatal(err)
	}
	if err := runInsertUtil([]string{path, "events", `{"id":4}`}); err != nil {
		t.Fatal(err)
	}
	if err := runCLI([]string{path, "INSERT INTO events VALUES (5); SELECT * FROM missing"}); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("expected the failing statement to return an error, got %v", err)
	}

	// Read the checkpoint on its own to verify that it includes the replayed
	// row as well as all subsequent writes.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err := tsql.LoadFromBytes(data)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = checkpoint.Close() })
	var out bytes.Buffer
	cfg := &Config{Tenant: "default", Mode: ModeCSV, Header: true}
	if _, err := execute(t.Context(), checkpoint, cfg, "SELECT id FROM events ORDER BY id", &out); err != nil {
		t.Fatal(err)
	}
	if got, want := out.String(), "id\n1\n2\n3\n4\n5\n"; got != want {
		t.Fatalf("checkpoint rows = %q, want %q", got, want)
	}
}

func TestFmtScalar(t *testing.T) {
	tests := []struct {
		v       any
		nullVal string
		want    string
	}{
		{nil, "", ""},
		{nil, "NULL", "NULL"},
		{"hello", "", "hello"},
		{float64(42), "", "42"},
		{float64(3.14), "", "3.14"},
	}
	for _, tc := range tests {
		got := fmtScalar(tc.v, tc.nullVal)
		if got != tc.want {
			t.Errorf("fmtScalar(%v, %q) = %q, want %q", tc.v, tc.nullVal, got, tc.want)
		}
	}
}

func TestOpenDatabase_Memory(t *testing.T) {
	db, savePath, err := openDatabase(":memory:")
	if err != nil {
		t.Fatalf("openDatabase: %v", err)
	}
	if db == nil {
		t.Fatal("expected non-nil db")
	}
	if savePath != "" {
		t.Errorf("expected empty savePath for :memory:, got %q", savePath)
	}
}

func TestOpenDatabase_NewFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db")
	db, savePath, err := openDatabase(path)
	if err != nil {
		t.Fatalf("openDatabase: %v", err)
	}
	if db == nil {
		t.Fatal("expected non-nil db")
	}
	if savePath != path {
		t.Errorf("expected savePath=%q, got %q", path, savePath)
	}
}

func TestPrintTables(t *testing.T) {
	db := setupTestDB(t)
	var buf bytes.Buffer
	printTables(&buf, db, "default")
	out := buf.String()
	if !strings.Contains(out, "users") {
		t.Errorf("expected 'users' in tables list, got:\n%s", out)
	}
}

func TestPrintSchema(t *testing.T) {
	db := setupTestDB(t)
	var buf bytes.Buffer
	if err := printSchema(&buf, db, "default", "users"); err != nil {
		t.Fatalf("printSchema: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "CREATE TABLE users") {
		t.Errorf("expected 'CREATE TABLE users', got:\n%s", out)
	}
}

// Ensure the Repl handleMeta dispatches new commands without error.
func TestReplHandleMeta_NewCommands(t *testing.T) {
	db := setupTestDB(t)
	cfg := &Config{Tenant: "default", Mode: ModeColumn, Header: true}
	var buf bytes.Buffer
	r := NewRepl(db, cfg, "", &buf)

	commands := []string{".help", ".tables", ".schema", ".count", ".stats"}
	for _, cmd := range commands {
		buf.Reset()
		if err := r.handleMeta(context.Background(), cmd); err != nil {
			t.Errorf("handleMeta(%q) error: %v", cmd, err)
		}
		if buf.Len() == 0 {
			t.Errorf("handleMeta(%q) produced no output", cmd)
		}
	}
}

func TestReplHandleMeta_Mode(t *testing.T) {
	db := setupTestDB(t)
	cfg := &Config{Tenant: "default", Mode: ModeColumn}
	var buf bytes.Buffer
	r := NewRepl(db, cfg, "", &buf)

	// Show current mode
	if err := r.handleMeta(context.Background(), ".mode"); err != nil {
		t.Fatalf("handleMeta(.mode): %v", err)
	}
	if !strings.Contains(buf.String(), "column") {
		t.Errorf("expected current mode in output, got:\n%s", buf.String())
	}

	// Change mode
	if err := r.handleMeta(context.Background(), ".mode json"); err != nil {
		t.Fatalf("handleMeta(.mode json): %v", err)
	}
	if cfg.Mode != ModeJSON {
		t.Errorf("expected mode=json, got %s", cfg.Mode)
	}
}

func TestReplHandleMeta_Timer(t *testing.T) {
	db := setupTestDB(t)
	cfg := &Config{Tenant: "default"}
	var buf bytes.Buffer
	r := NewRepl(db, cfg, "", &buf)

	if err := r.handleMeta(context.Background(), ".timer on"); err != nil {
		t.Fatalf("handleMeta(.timer on): %v", err)
	}
	if !cfg.Timer {
		t.Error("expected timer to be on")
	}

	buf.Reset()
	if err := r.handleMeta(context.Background(), ".timer"); err != nil {
		t.Fatalf("handleMeta(.timer): %v", err)
	}
	if !strings.Contains(buf.String(), "on") {
		t.Errorf("expected timer status, got:\n%s", buf.String())
	}

	if err := r.handleMeta(context.Background(), ".timer profile"); err != nil || !cfg.Profile || cfg.Timer {
		t.Fatalf("handleMeta(.timer profile): profile=%t timer=%t, err=%v", cfg.Profile, cfg.Timer, err)
	}
	buf.Reset()
	if err := r.handleMeta(context.Background(), ".timer"); err != nil || strings.TrimSpace(buf.String()) != "timer: profile" {
		t.Fatalf("profile status: output=%q, err=%v", buf.String(), err)
	}
	if err := r.handleMeta(context.Background(), ".timer off"); err != nil || cfg.Profile || cfg.Timer {
		t.Fatalf("handleMeta(.timer off): profile=%t timer=%t, err=%v", cfg.Profile, cfg.Timer, err)
	}
}

func TestReplHandleMeta_Dump(t *testing.T) {
	db := setupTestDB(t)
	cfg := &Config{Tenant: "default", Mode: ModeColumn}
	var buf bytes.Buffer
	r := NewRepl(db, cfg, "", &buf)

	if err := r.handleMeta(context.Background(), ".dump users"); err != nil {
		t.Fatalf("handleMeta(.dump users): %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "CREATE TABLE users") {
		t.Errorf("expected CREATE TABLE in dump, got:\n%s", out)
	}
	if !strings.Contains(out, "INSERT INTO") {
		t.Errorf("expected INSERT INTO in dump, got:\n%s", out)
	}
}

func TestReplHandleMetaSave(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	users, err := db.Get("default", "users")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 256 {
		users.Rows = append(users.Rows, []any{i + 3, "Ada", "ada@example.com"})
	}
	r := NewRepl(db, &Config{Tenant: "default"}, "", io.Discard)
	t.Chdir(t.TempDir())
	const path = "snapshot.gob"
	for _, invalid := range []string{
		".save", ".save --compact", ".save --unknown", ".save " + path + " --unknown",
		".save " + path + " --compact --compact",
	} {
		if err := r.handleMeta(context.Background(), invalid); err == nil || !strings.Contains(err.Error(), ".save FILE [--compact]") {
			t.Errorf("%q: want usage error, got %v", invalid, err)
		}
	}
	for _, file := range []string{path, "--compact", "--unknown"} {
		if _, err := os.Stat(file); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("malformed .save touched %q: %v", file, err)
		}
	}

	var legacySize int64
	for _, variant := range []struct {
		filename string
		option   string
	}{{"legacy.gob", ""}, {"compact.gob", " --compact"}} {
		path := variant.filename
		if err := r.handleMeta(context.Background(), ".save "+path+variant.option); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if variant.option == "" {
			legacySize = info.Size()
		} else if info.Size() >= legacySize {
			t.Fatalf("compact snapshot is %d bytes; legacy file is %d bytes", info.Size(), legacySize)
		}
		restored, err := tsql.LoadFromFile(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = restored.Close() })
		rows, err := restored.Get("default", "users")
		if err != nil {
			t.Fatal(err)
		}
		if len(rows.Rows) != len(users.Rows) || rows.Rows[0][1] != "Alice" {
			t.Fatalf("%s: restored %d rows", variant.filename, len(rows.Rows))
		}
	}
}

func TestReplCompactSaveRejectsDiskStorage(t *testing.T) {
	db, err := tsql.OpenDB(tsql.StorageConfig{Mode: tsql.ModeDisk, Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	t.Chdir(t.TempDir())
	const path = "snapshot.gob"
	r := NewRepl(db, &Config{Tenant: "default"}, "", io.Discard)
	if err := r.handleMeta(context.Background(), ".save "+path+" --compact"); err == nil || !strings.Contains(err.Error(), "compact") {
		t.Fatalf("expected an unsupported compact snapshot error, got %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected .save created %q: %v", path, err)
	}
}

func TestReplHandleMeta_Unknown(t *testing.T) {
	db := setupTestDB(t)
	cfg := &Config{Tenant: "default"}
	var buf bytes.Buffer
	r := NewRepl(db, cfg, "", &buf)

	err := r.handleMeta(context.Background(), ".nonexistent")
	if err == nil {
		t.Error("expected error for unknown meta command")
	}
	if !strings.Contains(fmt.Sprint(err), "unknown") {
		t.Errorf("expected 'unknown' in error, got: %v", err)
	}
}

func TestExecuteBSONRoundTrip(t *testing.T) {
	db := setupTestDB(t)
	cfg := &Config{Tenant: "default", Mode: ModeBSON}
	var out bytes.Buffer
	if _, err := execute(t.Context(), db, cfg, "SELECT id, name FROM users", &out); err != nil {
		t.Fatal(err)
	}
	result, err := tsql.ImportBSON(t.Context(), db, "default", "copies", &out, &tsql.ImportOptions{SampleRecords: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.RowsInserted != 2 {
		t.Fatal(result)
	}
	cfg.Mode = ModeJSON
	if _, err := execute(t.Context(), db, cfg, "SELECT name FROM copies ORDER BY id", &out); err != nil {
		t.Fatal(err)
	}
	var rows []struct{ Name string }
	if err := json.Unmarshal(out.Bytes(), &rows); err != nil || len(rows) != 2 || rows[0].Name != "Alice" || rows[1].Name != "Bob" {
		t.Fatalf("output %s: %v", out.String(), err)
	}
}
