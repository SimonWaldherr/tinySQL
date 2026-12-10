package main

import (
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	tinysql "github.com/SimonWaldherr/tinySQL"
)

func newTestWebState(t *testing.T) *webState {
	t.Helper()
	db := tinysql.NewDB()
	ctx := context.Background()

	// Create a test table
	stmt, err := tinysql.ParseSQL("CREATE TABLE users (id INT, name TEXT, email TEXT)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tinysql.Execute(ctx, db, "default", stmt); err != nil {
		t.Fatal(err)
	}

	stmt, err = tinysql.ParseSQL("INSERT INTO users (id, name, email) VALUES (1, 'Alice', 'alice@example.com')")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tinysql.Execute(ctx, db, "default", stmt); err != nil {
		t.Fatal(err)
	}

	stmt, err = tinysql.ParseSQL("INSERT INTO users (id, name, email) VALUES (2, 'Bob', 'bob@example.com')")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tinysql.Execute(ctx, db, "default", stmt); err != nil {
		t.Fatal(err)
	}

	return &webState{db: db, ctx: ctx, tenant: "default"}
}

func TestWebIndex(t *testing.T) {
	state := newTestWebState(t)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()
	state.handleIndex(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Errorf("expected text/html, got %s", ct)
	}
	if !strings.Contains(w.Body.String(), "tinySQL Migrate") {
		t.Error("expected page to contain 'tinySQL Migrate'")
	}
}

func TestWebQuery(t *testing.T) {
	state := newTestWebState(t)

	body := `{"sql":"SELECT * FROM users ORDER BY id"}`
	req := httptest.NewRequest(http.MethodPost, "/api/query", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	state.handleQuery(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	var resp apiResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if !resp.Success {
		t.Fatalf("expected success, got error: %s", resp.Error)
	}
	if resp.RowCount != 2 {
		t.Errorf("expected 2 rows, got %d", resp.RowCount)
	}
	if len(resp.Columns) != 3 {
		t.Errorf("expected 3 columns, got %d", len(resp.Columns))
	}
}

func TestWebCopyQueryToSQLite(t *testing.T) {
	state := newTestWebState(t)
	t.Cleanup(func() { _ = state.db.Close() })
	dst := migrationSource(t)
	const conn = "web_copy_sqlite"
	connRegistryMux.Lock()
	connRegistry[conn], connDrivers[conn] = dst, "sqlite"
	connRegistryMux.Unlock()
	t.Cleanup(func() {
		connRegistryMux.Lock()
		delete(connRegistry, conn)
		delete(connDrivers, conn)
		connRegistryMux.Unlock()
	})
	for _, test := range []struct {
		sql    string
		status int
		count  int
		text   string
	}{
		{`COPY SELECT * FROM users WHERE id < 0 INTO ` + conn + `.empty`, http.StatusOK, 0, "No data to copy"},
		{`COPY SELECT * FROM missing INTO ` + conn + `.missing`, http.StatusInternalServerError, 0, "execute error:"},
		{`COPY SELECT * FROM users INTO ` + conn + `.copied`, http.StatusOK, 2, "Copied 2 rows"},
	} {
		body, err := json.Marshal(map[string]string{"sql": test.sql})
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		state.handleQuery(w, httptest.NewRequest(http.MethodPost, "/api/query", bytes.NewReader(body)))
		var resp apiResponse
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || w.Code != test.status || resp.RowCount != test.count || !strings.Contains(resp.Message+resp.Error, test.text) {
			t.Fatalf("%s: status=%d, response=%s, error=%v", test.sql, w.Code, w.Body, err)
		}
	}
}

func TestWebQueryError(t *testing.T) {
	state := newTestWebState(t)

	body := `{"sql":"SELECT * FROM nonexistent"}`
	req := httptest.NewRequest(http.MethodPost, "/api/query", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	state.handleQuery(w, req)

	var resp apiResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if resp.Error == "" {
		t.Error("expected error for nonexistent table")
	}
}

func TestWebQueryEmptySQL(t *testing.T) {
	state := newTestWebState(t)

	body := `{"sql":""}`
	req := httptest.NewRequest(http.MethodPost, "/api/query", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	state.handleQuery(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestWebQueryMethodNotAllowed(t *testing.T) {
	state := newTestWebState(t)

	req := httptest.NewRequest(http.MethodGet, "/api/query", nil)
	w := httptest.NewRecorder()
	state.handleQuery(w, req)

	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("expected 405, got %d", w.Code)
	}
}

func TestWebTables(t *testing.T) {
	state := newTestWebState(t)

	req := httptest.NewRequest(http.MethodGet, "/api/tables", nil)
	w := httptest.NewRecorder()
	state.handleTables(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}

	var resp apiResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode: %v", err)
	}
	if !resp.Success {
		t.Fatal("expected success")
	}
	if len(resp.Tables) != 1 {
		t.Errorf("expected 1 table, got %d", len(resp.Tables))
	}
	if resp.Tables[0].Name != "users" {
		t.Errorf("expected table 'users', got '%s'", resp.Tables[0].Name)
	}
}

func TestWebConnections(t *testing.T) {
	state := newTestWebState(t)

	req := httptest.NewRequest(http.MethodGet, "/api/connections", nil)
	w := httptest.NewRecorder()
	state.handleConnections(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}

	var resp apiResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if !resp.Success {
		t.Error("expected success")
	}
}

func TestWebExportJSON(t *testing.T) {
	state := newTestWebState(t)

	body := `{"sql":"SELECT * FROM users","format":"json"}`
	req := httptest.NewRequest(http.MethodPost, "/api/export", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	state.handleAPIExport(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("expected application/json, got %s", ct)
	}
}

func TestWebExportCSV(t *testing.T) {
	state := newTestWebState(t)

	body := `{"sql":"SELECT * FROM users","format":"csv"}`
	req := httptest.NewRequest(http.MethodPost, "/api/export", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	state.handleAPIExport(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); ct != "text/csv" {
		t.Errorf("expected text/csv, got %s", ct)
	}
}

func TestWebExportRejectsDDL(t *testing.T) {
	state := newTestWebState(t)

	body := `{"sql":"CREATE TABLE exported (id INT)","format":"csv"}`
	req := httptest.NewRequest(http.MethodPost, "/api/export", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	state.handleAPIExport(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "export requires") {
		t.Errorf("expected export requires error, got %s", w.Body.String())
	}
}

func TestWebImportFileYAML(t *testing.T) {
	state := &webState{db: tinysql.NewDB(), ctx: context.Background(), tenant: "default"}

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	filePart, err := writer.CreateFormFile("file", "users.yaml")
	if err != nil {
		t.Fatalf("CreateFormFile: %v", err)
	}
	if _, err := filePart.Write([]byte("- id: 1\n  name: Alice\n- id: 2\n  name: Bob\n")); err != nil {
		t.Fatalf("write file part: %v", err)
	}
	if err := writer.WriteField("table", "yaml_users"); err != nil {
		t.Fatalf("WriteField: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close multipart writer: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/import-file", &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	w := httptest.NewRecorder()
	state.handleImportFile(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var resp apiResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if !resp.Success {
		t.Fatalf("expected success, got error: %s", resp.Error)
	}

	stmt, err := tinysql.ParseSQL("SELECT * FROM yaml_users")
	if err != nil {
		t.Fatalf("ParseSQL failed: %v", err)
	}
	result, err := tinysql.Execute(state.ctx, state.db, state.tenant, stmt)
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if len(result.Rows) != 2 {
		t.Fatalf("expected 2 imported rows, got %d", len(result.Rows))
	}
}

func TestWebDDLQuery(t *testing.T) {
	state := newTestWebState(t)

	body := `{"sql":"CREATE TABLE test (id INT, val TEXT)"}`
	req := httptest.NewRequest(http.MethodPost, "/api/query", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	state.handleQuery(w, req)

	var resp apiResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if !resp.Success {
		t.Errorf("expected success for DDL, got error: %s", resp.Error)
	}
	if resp.Message != "OK" {
		t.Errorf("expected 'OK' message, got '%s'", resp.Message)
	}
}
