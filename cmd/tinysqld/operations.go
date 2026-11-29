package main

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	tinysql "github.com/SimonWaldherr/tinySQL"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func (d *daemon) handleFlush(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !d.ready.Load() {
		writeErrorJSON(w, http.StatusServiceUnavailable, "server not ready")
		return
	}
	if !d.flushing.CompareAndSwap(false, true) {
		writeErrorJSON(w, http.StatusConflict, "a storage flush is already running")
		return
	}
	defer d.flushing.Store(false)

	health := d.inst.Health()
	if !health.OK || !d.ready.Load() {
		writeErrorJSON(w, http.StatusServiceUnavailable, "server not ready")
		return
	}
	if health.ReadOnly {
		writeErrorJSON(w, http.StatusForbidden, "database is read-only")
		return
	}
	if r.Context().Err() != nil {
		return
	}
	start := time.Now()
	operation, err := flushStorage(d.inst.DB)
	if errors.Is(err, storage.ErrAdvancedWALCheckpointActiveTransactions) {
		writeErrorJSON(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		log.Printf("admin storage flush: %v", err)
		writeErrorJSON(w, http.StatusInternalServerError, "storage flush failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success":      true,
		"operation":    operation,
		"storage_mode": health.ModeName,
		"elapsed_ms":   time.Since(start).Milliseconds(),
	})
}

func flushStorage(db *tinysql.DB) (operation string, err error) {
	if wal := db.AdvancedWAL(); wal != nil {
		return "checkpoint", wal.Checkpoint(db)
	}
	if wal := db.WAL(); wal != nil {
		// Keep the snapshot and replay watermark at the same write boundary.
		db.LockContentForRead()
		defer db.UnlockContentForRead()
		return "checkpoint", wal.Checkpoint(db)
	}
	return "sync", db.Sync()
}

func (d *daemon) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	health := d.inst.Health()
	stats := health.BackendStats
	metrics := []struct {
		name, kind, help string
		value            any
	}{
		{"database_healthy", "gauge", "Whether the database is open and healthy.", metricFlag(health.OK)},
		{"ready", "gauge", "Whether the daemon is ready to serve requests.", metricFlag(d.ready.Load() && health.OK)},
		{"read_only", "gauge", "Whether the database rejects writes.", metricFlag(health.ReadOnly)},
		{"uptime_seconds", "gauge", "Time since the daemon started in seconds.", time.Since(d.startedAt).Seconds()},
		{"memory_used_bytes", "gauge", "Storage backend memory usage in bytes.", stats.MemoryUsedBytes},
		{"memory_limit_bytes", "gauge", "Storage backend memory limit in bytes.", stats.MemoryLimitBytes},
		{"disk_used_bytes", "gauge", "Storage backend disk usage in bytes.", stats.DiskUsedBytes},
		{"cache_hit_rate", "gauge", "Storage backend cache hit rate from zero to one.", stats.CacheHitRate},
		{"sync_count_total", "counter", "Storage backend sync operations.", stats.SyncCount},
		{"load_count_total", "counter", "Storage backend load operations.", stats.LoadCount},
		{"cache_evictions_total", "counter", "Storage backend cache evictions.", stats.EvictionCount},
		{"cache_admission_rejects_total", "counter", "Cache admissions rejected because a table exceeded the memory budget.", stats.AdmissionRejects},
		{"cache_largest_rejected_bytes", "gauge", "Largest table that exceeded the cache budget in bytes.", stats.LargestRejectedBytes},
		{"table_writes_total", "counter", "Table files written by the storage backend.", stats.TableWrites},
	}
	var out strings.Builder
	for _, metric := range metrics {
		name := "tinysql_" + metric.name
		fmt.Fprintf(&out, "# HELP %s %s\n# TYPE %s %s\n%s %v\n",
			name, metric.help, name, metric.kind, name, metric.value)
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = fmt.Fprint(w, out.String())
}

func metricFlag(b bool) int {
	if b {
		return 1
	}
	return 0
}
