package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tinysql "github.com/SimonWaldherr/tinySQL"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestDaemonFlushAndMetrics(t *testing.T) {
	d := newTestDaemon(t)
	handler := d.routes()
	postJSON(t, handler, "/api/exec", map[string]any{"sql": "CREATE TABLE audit (id INT)"})
	postJSON(t, handler, "/api/exec", map[string]any{"sql": "INSERT INTO audit VALUES (1)"})
	d.authToken = "test-token"

	call := func(method, path, token string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, rec.Code, want, rec.Body.String())
		}
		return rec
	}
	const flush = "/api/admin/flush"
	call("POST", flush, "", http.StatusUnauthorized)
	call("GET", "/metrics", "", http.StatusUnauthorized)
	if got := call("GET", flush, "test-token", http.StatusMethodNotAllowed).Header().Get("Allow"); got != "POST" {
		t.Fatalf("Allow = %q, want POST", got)
	}
	d.flushing.Store(true)
	call("POST", flush, "test-token", http.StatusConflict)
	d.flushing.Store(false)
	d.inst.DB.SetReadOnly(true)
	call("POST", flush, "test-token", http.StatusForbidden)
	d.inst.DB.SetReadOnly(false)
	before := d.inst.Health().LastSyncAt
	rec := call("POST", flush, "test-token", http.StatusOK)
	if !strings.Contains(rec.Body.String(), `"operation":"sync"`) || !d.inst.Health().LastSyncAt.After(before) {
		t.Fatalf("sync did not complete: %s", rec.Body.String())
	}

	rec = call("GET", "/metrics", "test-token", http.StatusOK)
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/plain; version=0.0.4") {
		t.Errorf("metrics Content-Type = %q", got)
	}
	for _, sample := range []string{"tinysql_ready 1\n", "tinysql_database_healthy 1\n",
		"# TYPE tinysql_sync_count_total counter\n", "# TYPE tinysql_disk_used_bytes gauge\n"} {
		if !strings.Contains(rec.Body.String(), sample) {
			t.Errorf("missing metric %q", sample)
		}
	}
	d.ready.Store(false)
	call("POST", flush, "test-token", http.StatusServiceUnavailable)
	rec = call("GET", "/metrics", "test-token", http.StatusOK)
	if !strings.Contains(rec.Body.String(), "tinysql_ready 0\n") {
		t.Errorf("metrics omit withdrawn readiness: %s", rec.Body.String())
	}
}

func TestDaemonFlushCheckpointsWAL(t *testing.T) {
	for _, mode := range []tinysql.StorageMode{tinysql.ModeWAL, storage.ModeAdvancedWAL} {
		t.Run(mode.String(), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			inst, err := tinysql.OpenEnterprise(tinysql.StorageConfig{Mode: mode, Path: path}, "default")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = inst.Close() })
			handler := newDaemon(inst, daemonConfig{}).routes()
			postJSON(t, handler, "/api/exec", map[string]any{"sql": "CREATE TABLE log (message TEXT)"})
			postJSON(t, handler, "/api/exec", map[string]any{"sql": "INSERT INTO log VALUES ('persisted')"})
			if wal := inst.DB.AdvancedWAL(); wal != nil {
				const txID = 10000
				if _, err := wal.LogBegin(txID); err != nil {
					t.Fatal(err)
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest("POST", "/api/admin/flush", nil))
				_, err := wal.LogAbort(txID)
				if err != nil || rec.Code != http.StatusConflict {
					t.Fatalf("flush with active transaction returned %d, abort err = %v", rec.Code, err)
				}
				path += ".checkpoint"
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest("POST", "/api/admin/flush", nil))
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"operation":"checkpoint"`) {
				t.Fatalf("checkpoint returned %d: %s", rec.Code, rec.Body.String())
			}
			file, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			snapshot, err := tinysql.LoadFromReader(file)
			if err != nil {
				t.Fatal(err)
			}
			defer snapshot.Close()
			result, err := tinysql.ExecSQL(context.Background(), snapshot, "default", "SELECT message FROM log")
			if err != nil || len(result.Rows) != 1 || result.Rows[0]["message"] != "persisted" {
				t.Fatalf("checkpoint query: result=%+v err=%v", result, err)
			}
		})
	}
}

func TestDaemonListenerErrorWithdrawsReadiness(t *testing.T) {
	d := newTestDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := d.serveHTTP(ctx, &http.Server{Addr: "invalid:listen:address", Handler: d.routes()}, time.Second)
	if err == nil || d.ready.Load() {
		t.Fatalf("listen error = %v, ready = %t", err, d.ready.Load())
	}
}
