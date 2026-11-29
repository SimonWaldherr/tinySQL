package main

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestServePreservesBindAndDatabaseCloseErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot-dir")
	db, err := storage.OpenDB(storage.StorageConfig{
		Mode: storage.ModeMemory,
		Path: filepath.Join(path, "snapshot.gob"),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Make the final snapshot fail after the database has opened.
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s := newServer(db, "default", "", nil, nil, nil)
	err = s.serve("bad-address", "", tls.VersionTLS12, nil)
	var listenErr *net.OpError
	var closeErr *os.PathError
	if !errors.As(err, &listenErr) || !errors.As(err, &closeErr) {
		t.Fatalf("expected both listener and database errors, got %v", err)
	}
	if s.isReady() {
		t.Fatal("server stayed ready after failed startup")
	}
}

func TestHTTPRecoveryWritesJSONBeforeResponseStarts(t *testing.T) {
	s := &server{metrics: newMetricsRegistry()}
	h := s.instrumentHTTP("/test", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", "123")
		panic("internal panic payload")
	})
	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest(http.MethodGet, "/test", nil))
	if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "internal server error") ||
		strings.Contains(rec.Body.String(), "internal panic payload") {
		t.Fatalf("unexpected response: %d %s", rec.Code, rec.Body)
	}
	if rec.Header().Get("Content-Encoding") != "" || rec.Header().Get("Content-Length") != "" {
		t.Fatalf("unexpected response headers: %v", rec.Header())
	}
	assertHTTPFailureMetric(t, s)
}

func TestHTTPRecoveryAbortsPartialResponse(t *testing.T) {
	for _, method := range []string{"header", "write", "flush", "abort"} {
		t.Run(method, func(t *testing.T) {
			s := &server{metrics: newMetricsRegistry()}
			h := s.instrumentHTTP("/test", func(w http.ResponseWriter, _ *http.Request) {
				switch method {
				case "header":
					w.WriteHeader(http.StatusOK)
				case "write":
					fmt.Fprint(w, "first record\n")
				case "flush":
					if err := http.NewResponseController(w).Flush(); err != nil {
						t.Fatal(err)
					}
				case "abort":
					panic(http.ErrAbortHandler)
				}
				panic("incomplete stream")
			})
			rec := httptest.NewRecorder()
			defer func() {
				if caught := recover(); caught != http.ErrAbortHandler {
					t.Fatalf("recovered %v, want http.ErrAbortHandler", caught)
				}
				wantBody := ""
				if method == "write" {
					wantBody = "first record\n"
				}
				if rec.Code != http.StatusOK || rec.Body.String() != wantBody {
					t.Fatalf("response changed during abort: %d %q", rec.Code, rec.Body.String())
				}
				assertHTTPFailureMetric(t, s)
			}()
			h(rec, httptest.NewRequest(http.MethodGet, "/test", nil))
		})
	}
}

func assertHTTPFailureMetric(t *testing.T, s *server) {
	t.Helper()
	if got := s.metrics.PrometheusText(); !strings.Contains(got, `tinysql_requests_total{protocol="http",route="/test",method="GET",status="500"} 1`) {
		t.Fatalf("HTTP panic telemetry missing:\n%s", got)
	}
}
