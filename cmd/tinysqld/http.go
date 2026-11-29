package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	tinysql "github.com/SimonWaldherr/tinySQL"
	"github.com/SimonWaldherr/tinySQL/jobs"
)

type daemonConfig struct {
	DefaultTenant  string
	AuthToken      string
	RequestTimeout time.Duration
	MaxBodyBytes   int64
	MaxSQLBytes    int
	Analytics      bool
	// Tiles enables the public /tiles/ XYZ endpoint (see tiles.go).
	Tiles bool
}

type daemon struct {
	inst           *tinysql.Instance
	defaultTenant  string
	authToken      string
	requestTimeout time.Duration
	maxBodyBytes   int64
	maxSQLBytes    int
	analytics      bool
	tiles          bool
	startedAt      time.Time
	ready          atomic.Bool
	flushing       atomic.Bool
	// tileQueryCache holds parsed/planned ASTs for the tile-serving hot path
	// (tiles.go), keyed by the exact literal SQL text a tile request builds.
	// A map viewport re-requests the same handful of z/x/y tiles from many
	// clients, so caching by literal text -- not just a generic query cache --
	// turns repeat tile fetches into a parse-free plan reuse instead of a fresh
	// ParseSQL on every HTTP request. See executeTileSQL.
	tileQueryCache *tinysql.QueryCache
	// Versioned metadata results keep ordinary tile GETs from materializing
	// the same tiny metadata table on every request.
	tileMetadataMu sync.RWMutex
	tileMetadata   map[tileMetadataCacheKey]tileMetadataCacheEntry
}

type sqlRequest struct {
	Tenant    string `json:"tenant,omitempty"`
	SQL       string `json:"sql"`
	TimeoutMS int64  `json:"timeout_ms,omitempty"`
}

type runJobRequest struct {
	Tenant    string `json:"tenant,omitempty"`
	Name      string `json:"name"`
	TimeoutMS int64  `json:"timeout_ms,omitempty"`
}

type createJobRequest struct {
	Name         string `json:"name"`
	SQL          string `json:"sql"`
	ScheduleType string `json:"schedule_type,omitempty"`
	CronExpr     string `json:"cron_expr,omitempty"`
	IntervalMS   int64  `json:"interval_ms,omitempty"`
	RunAt        string `json:"run_at,omitempty"`
	Timezone     string `json:"timezone,omitempty"`
	Enabled      *bool  `json:"enabled,omitempty"`
	CatchUp      bool   `json:"catch_up,omitempty"`
	NoOverlap    bool   `json:"no_overlap,omitempty"`
	MaxRuntimeMS int64  `json:"max_runtime_ms,omitempty"`
}

type sqlResponse struct {
	Success  bool              `json:"success"`
	Columns  []string          `json:"columns,omitempty"`
	Rows     []tinysql.Row     `json:"rows,omitempty"`
	Error    string            `json:"error,omitempty"`
	SQLState string            `json:"sql_state,omitempty"`
	Meta     map[string]string `json:"meta,omitempty"`
}

func newDaemon(inst *tinysql.Instance, cfg daemonConfig) *daemon {
	defaultTenant := strings.TrimSpace(cfg.DefaultTenant)
	if defaultTenant == "" {
		defaultTenant = "default"
	}
	maxBodyBytes := cfg.MaxBodyBytes
	if maxBodyBytes <= 0 {
		maxBodyBytes = 1 << 20
	}
	maxSQLBytes := cfg.MaxSQLBytes
	if maxSQLBytes <= 0 {
		maxSQLBytes = 1 << 20
	}
	d := &daemon{
		inst:           inst,
		defaultTenant:  defaultTenant,
		authToken:      strings.TrimSpace(cfg.AuthToken),
		requestTimeout: cfg.RequestTimeout,
		maxBodyBytes:   maxBodyBytes,
		maxSQLBytes:    maxSQLBytes,
		analytics:      cfg.Analytics,
		tiles:          cfg.Tiles,
		startedAt:      time.Now(),
		tileQueryCache: tinysql.NewQueryCache(4096),
		tileMetadata:   make(map[tileMetadataCacheKey]tileMetadataCacheEntry),
	}
	d.ready.Store(true)
	return d
}

func (d *daemon) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", d.handleHealth)
	mux.HandleFunc("/readyz", d.handleReady)
	mux.HandleFunc("/metrics", d.requireAuth(d.handleMetrics))
	mux.HandleFunc("/api/status", d.requireAuth(d.handleStatus))
	mux.HandleFunc("/api/admin/flush", d.requireAuth(d.handleFlush))
	mux.HandleFunc("/api/analytics/vector", d.requireAuth(d.handleVectorAnalytics))
	mux.HandleFunc("/api/exec", d.requireAuth(d.handleExec))
	mux.HandleFunc("/api/query", d.requireAuth(d.handleQuery))
	mux.HandleFunc("/api/catalog/tables", d.requireAuth(d.handleCatalogTables))
	mux.HandleFunc("/api/catalog/columns", d.requireAuth(d.handleCatalogColumns))
	mux.HandleFunc("/api/jobs", d.requireAuth(d.handleJobs))
	mux.HandleFunc("/api/job-history", d.requireAuth(d.handleJobHistory))
	mux.HandleFunc("/api/jobs/run", d.requireAuth(d.handleRunJob))
	if d.tiles {
		// Deliberately outside requireAuth: a browser cannot attach an
		// Authorization header to an <img>/map tile request, so a bearer-token
		// gate would make the endpoint unusable for its only purpose. It is off
		// unless -tiles is passed, so nothing is exposed by default. Put a proxy
		// in front for referer/IP restrictions or signed URLs.
		mux.HandleFunc("/tiles/", d.handleTiles)
	}
	return mux
}

func (d *daemon) handleVectorAnalytics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !d.analytics {
		writeErrorJSON(w, http.StatusNotFound, "analytics disabled")
		return
	}
	writeJSON(w, http.StatusOK, tinysql.VectorCacheAnalytics())
}

func (d *daemon) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	health := d.inst.Health()
	status := http.StatusOK
	if !health.OK {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, healthResponse(health))
}

func (d *daemon) handleReady(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	health := d.inst.Health()
	if !d.ready.Load() || !health.OK {
		writeErrorJSON(w, http.StatusServiceUnavailable, "server not ready")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ready": true, "health": healthResponse(health)})
}

func (d *daemon) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	stats := d.inst.DB.BackendStats()
	health := d.inst.Health()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":            true,
		"ready":         d.ready.Load(),
		"time":          time.Now().Format(time.RFC3339),
		"uptime":        time.Since(d.startedAt).String(),
		"mode":          d.inst.Mode.String(),
		"tenant":        d.defaultTenant,
		"storage_mode":  d.inst.DB.StorageMode().String(),
		"tables":        len(d.inst.DB.ListTables(d.defaultTenant)),
		"job_scheduler": d.inst.DB.JobScheduler() != nil,
		"health":        healthResponse(health),
		"backend_stats": map[string]any{
			"tables_in_memory":   stats.TablesInMemory,
			"tables_on_disk":     stats.TablesOnDisk,
			"memory_used_bytes":  stats.MemoryUsedBytes,
			"memory_limit_bytes": stats.MemoryLimitBytes,
			"disk_used_bytes":    stats.DiskUsedBytes,
			"cache_hit_rate":     stats.CacheHitRate,
			"sync_count":         stats.SyncCount,
			"load_count":         stats.LoadCount,
			"eviction_count":     stats.EvictionCount,
			// Nonzero admission_rejects means some table exceeds
			// memory_limit_bytes and is decoded from disk on every access;
			// largest_rejected_bytes is the budget it would take to cache it.
			"admission_rejects":      stats.AdmissionRejects,
			"largest_rejected_bytes": stats.LargestRejectedBytes,
		},
	})
}

func healthResponse(health tinysql.DBHealth) map[string]any {
	recovery := map[string]any{
		"mode":                   health.Recovery.Mode.String(),
		"path":                   health.Recovery.Path,
		"checkpoint_loaded":      health.Recovery.CheckpointLoaded,
		"recovered_transactions": health.Recovery.RecoveredTransactions,
		"recovered_operations":   health.Recovery.RecoveredOperations,
		"truncated":              health.Recovery.Truncated,
	}
	if !health.Recovery.RecoveredAt.IsZero() {
		recovery["recovered_at"] = health.Recovery.RecoveredAt.Format(time.RFC3339)
	}
	out := map[string]any{
		"ok":                  health.OK,
		"storage_mode":        health.ModeName,
		"path":                health.Path,
		"closed":              health.Closed,
		"closing":             health.Closing,
		"scheduler_running":   health.SchedulerRunning,
		"wal_active":          health.WALActive,
		"advanced_wal_active": health.AdvancedWALActive,
		"tenants":             health.Tenants,
		"tables":              health.Tables,
		"recovery":            recovery,
	}
	if !health.LastSyncAt.IsZero() {
		out["last_sync_at"] = health.LastSyncAt.Format(time.RFC3339)
	}
	if !health.LastCloseAt.IsZero() {
		out["last_close_at"] = health.LastCloseAt.Format(time.RFC3339)
	}
	if health.Error != "" {
		out["error"] = health.Error
	}
	return out
}

func (d *daemon) handleExec(w http.ResponseWriter, r *http.Request) {
	d.handleSQL(w, r)
}

func (d *daemon) handleQuery(w http.ResponseWriter, r *http.Request) {
	d.handleSQL(w, r)
}

func (d *daemon) handleCatalogTables(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	tenant := d.tenantOrDefault(r.URL.Query().Get("tenant"))
	d.writeCatalogQuery(w, r, tenant, "SELECT schema, name, type, rows FROM catalog.tables")
}

func (d *daemon) handleCatalogColumns(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	tenant := d.tenantOrDefault(r.URL.Query().Get("tenant"))
	d.writeCatalogQuery(w, r, tenant, "SELECT tenant, table_name, name, position, data_type, constraint, is_nullable, fk_table, fk_column FROM sys.columns")
}

func (d *daemon) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		tenant := d.tenantOrDefault(r.URL.Query().Get("tenant"))
		d.writeCatalogQuery(w, r, tenant, "SELECT name, enabled, schedule_type, cron_expr, interval_ms, run_at, timezone, catch_up, no_overlap, max_runtime_ms, last_run_at, next_run_at, created_at, updated_at FROM catalog.jobs")
	case http.MethodPost:
		d.handleCreateJob(w, r)
	default:
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (d *daemon) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var req createJobRequest
	if err := decodeJSONBody(w, r, d.maxBodyBytes, &req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	job, err := buildCatalogJob(req)
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := d.inst.DB.RegisterJob(job); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := d.inst.DB.Sync(); err != nil {
		writeErrorJSON(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"success": true,
		"job":     jobResponse(job),
	})
}

func (d *daemon) handleJobHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	tenant := d.tenantOrDefault(r.URL.Query().Get("tenant"))
	d.writeCatalogQuery(w, r, tenant, "SELECT run_id, job_name, started_at, finished_at, duration_ms, status, error_message FROM catalog.job_history")
}

func (d *daemon) writeCatalogQuery(w http.ResponseWriter, r *http.Request, tenant, sqlText string) {
	ctx, cancel, err := d.requestContext(r.Context(), 0)
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, err.Error())
		return
	}
	defer cancel()
	rs, err := d.executeSQL(ctx, tenant, sqlText)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, sqlErrorResponse(err))
		return
	}
	writeJSON(w, http.StatusOK, sqlResponse{
		Success: true,
		Columns: rs.Cols,
		Rows:    rs.Rows,
		Meta:    map[string]string{"tenant": tenant},
	})
}

func (d *daemon) handleRunJob(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req runJobRequest
	if err := decodeJSONBody(w, r, d.maxBodyBytes, &req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		writeErrorJSON(w, http.StatusBadRequest, "job name must not be empty")
		return
	}
	job, err := d.inst.DB.Catalog().GetJob(name)
	if err != nil {
		writeErrorJSON(w, http.StatusNotFound, err.Error())
		return
	}
	ctx, cancel, err := d.requestContext(r.Context(), req.TimeoutMS)
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, err.Error())
		return
	}
	defer cancel()

	tenant := d.tenantOrDefault(req.Tenant)
	started := time.Now()
	status := "SUCCEEDED"
	errMsg := ""
	executor := tinysql.NewSQLJobExecutor(d.inst.DB, tenant)
	if _, err := executor.ExecuteSQL(ctx, job.SQLText); err != nil {
		status = "FAILED"
		errMsg = err.Error()
	}
	finished := time.Now()
	if ctx.Err() != nil && status == "SUCCEEDED" {
		status = "CANCELED"
		errMsg = ctx.Err().Error()
	}
	if err := d.inst.DB.Catalog().UpdateJobRuntimePtr(job.Name, started, job.NextRunAt); err != nil {
		writeErrorJSON(w, http.StatusInternalServerError, err.Error())
		return
	}
	if err := d.inst.DB.Catalog().AddJobHistory(&tinysql.CatalogJobHistory{
		JobName:      job.Name,
		StartedAt:    started,
		FinishedAt:   finished,
		DurationMs:   finished.Sub(started).Milliseconds(),
		Status:       status,
		ErrorMessage: errMsg,
	}); err != nil {
		writeErrorJSON(w, http.StatusInternalServerError, err.Error())
		return
	}
	if err := d.inst.DB.Sync(); err != nil {
		writeErrorJSON(w, http.StatusInternalServerError, err.Error())
		return
	}
	resp := map[string]any{
		"success":     status == "SUCCEEDED",
		"job_name":    job.Name,
		"tenant":      tenant,
		"status":      status,
		"duration_ms": finished.Sub(started).Milliseconds(),
	}
	if errMsg != "" {
		resp["error"] = errMsg
	}
	if status == "SUCCEEDED" {
		writeJSON(w, http.StatusOK, resp)
		return
	}
	writeJSON(w, http.StatusBadRequest, resp)
}

func (d *daemon) handleSQL(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req sqlRequest
	if err := decodeJSONBody(w, r, d.maxBodyBytes, &req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	sqlText, err := d.normalizeSQL(req.SQL)
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel, err := d.requestContext(r.Context(), req.TimeoutMS)
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, err.Error())
		return
	}
	defer cancel()

	tenant := d.tenantOrDefault(req.Tenant)
	rs, err := d.executeSQL(ctx, tenant, sqlText)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, sqlErrorResponse(err))
		return
	}
	resp := sqlResponse{
		Success: true,
		Meta: map[string]string{
			"tenant": tenant,
		},
	}
	if rs != nil {
		resp.Columns = rs.Cols
		resp.Rows = rs.Rows
	}
	writeJSON(w, http.StatusOK, resp)
}

func (d *daemon) executeSQL(ctx context.Context, tenant, sqlText string) (*tinysql.ResultSet, error) {
	stmt, err := tinysql.ParseSQL(sqlText)
	if err != nil {
		return nil, tinysql.WithSQLState(tinysql.SQLStateSyntaxError, err)
	}
	return tinysql.Execute(ctx, d.inst.DB, tenant, stmt)
}

// executeTileSQL runs SQL built by the tile-serving path (tiles.go) through
// d.tileQueryCache instead of ParseSQL, so a tile that has already been
// requested once -- the common case, since a map viewport is a handful of
// tiles re-fetched by every client that pans across it -- reuses the parsed
// statement and its cached access-plan shape instead of paying a fresh parse
// on every HTTP request. Every literal in the SQL is either the validated
// tileset name (tilesetName) or an integer produced by tileScalar, so caching
// by exact text carries no injection risk and the cache is bounded (LRU), so
// an unbounded stream of distinct tile coordinates just evicts cold entries
// rather than growing without limit.
func (d *daemon) executeTileSQL(ctx context.Context, tenant, sqlText string) (*tinysql.ResultSet, error) {
	compiled, err := tinysql.Compile(d.tileQueryCache, sqlText)
	if err != nil {
		return nil, tinysql.WithSQLState(tinysql.SQLStateSyntaxError, err)
	}
	return tinysql.ExecuteCompiled(ctx, d.inst.DB, tenant, compiled)
}

func buildCatalogJob(req createJobRequest) (*tinysql.CatalogJob, error) {
	cfg := jobs.Config{
		Name:         req.Name,
		SQL:          req.SQL,
		ScheduleType: req.ScheduleType,
		CronExpr:     req.CronExpr,
		IntervalMs:   req.IntervalMS,
		Timezone:     req.Timezone,
		Enabled:      req.Enabled,
		CatchUp:      req.CatchUp,
		NoOverlap:    req.NoOverlap,
		MaxRuntimeMs: req.MaxRuntimeMS,
	}
	if strings.TrimSpace(req.RunAt) != "" {
		runAt, err := time.Parse(time.RFC3339, strings.TrimSpace(req.RunAt))
		if err != nil {
			return nil, fmt.Errorf("run_at must be RFC3339: %w", err)
		}
		cfg.RunAt = &runAt
	}
	return jobs.Build(cfg)
}

func jobResponse(job *tinysql.CatalogJob) map[string]any {
	out := map[string]any{
		"name":           job.Name,
		"sql":            job.SQLText,
		"enabled":        job.Enabled,
		"schedule_type":  job.ScheduleType,
		"cron_expr":      job.CronExpr,
		"interval_ms":    job.IntervalMs,
		"timezone":       job.Timezone,
		"catch_up":       job.CatchUp,
		"no_overlap":     job.NoOverlap,
		"max_runtime_ms": job.MaxRuntimeMs,
	}
	if job.RunAt != nil {
		out["run_at"] = job.RunAt.Format(time.RFC3339)
	}
	if job.LastRunAt != nil {
		out["last_run_at"] = job.LastRunAt.Format(time.RFC3339)
	}
	if job.NextRunAt != nil {
		out["next_run_at"] = job.NextRunAt.Format(time.RFC3339)
	}
	if !job.CreatedAt.IsZero() {
		out["created_at"] = job.CreatedAt.Format(time.RFC3339)
	}
	if !job.UpdatedAt.IsZero() {
		out["updated_at"] = job.UpdatedAt.Format(time.RFC3339)
	}
	return out
}

func sqlErrorResponse(err error) sqlResponse {
	resp := sqlResponse{Success: false, Error: err.Error()}
	var stateErr *tinysql.SQLStateError
	if errors.As(err, &stateErr) && stateErr.Unwrap() != nil {
		resp.Error = stateErr.Unwrap().Error()
	}
	if state := tinysql.SQLState(err); state != "" {
		resp.SQLState = state
	}
	return resp
}

func (d *daemon) tenantOrDefault(tenant string) string {
	tenant = strings.TrimSpace(tenant)
	if tenant == "" {
		return d.defaultTenant
	}
	return tenant
}

func (d *daemon) normalizeSQL(sqlText string) (string, error) {
	sqlText = strings.TrimSpace(sqlText)
	if sqlText == "" {
		return "", fmt.Errorf("sql must not be empty")
	}
	if d.maxSQLBytes > 0 && len(sqlText) > d.maxSQLBytes {
		return "", fmt.Errorf("sql exceeds max length (%d bytes)", d.maxSQLBytes)
	}
	return sqlText, nil
}

func (d *daemon) requestContext(parent context.Context, timeoutMS int64) (context.Context, context.CancelFunc, error) {
	if timeoutMS < 0 {
		return nil, nil, fmt.Errorf("timeout_ms must be >= 0")
	}
	if timeoutMS > 0 {
		timeout := time.Duration(timeoutMS) * time.Millisecond
		if timeout <= 0 {
			return nil, nil, fmt.Errorf("timeout_ms is out of range")
		}
		if d.requestTimeout > 0 && timeout > d.requestTimeout {
			timeout = d.requestTimeout
		}
		ctx, cancel := context.WithTimeout(parent, timeout)
		return ctx, cancel, nil
	}
	if d.requestTimeout > 0 {
		ctx, cancel := context.WithTimeout(parent, d.requestTimeout)
		return ctx, cancel, nil
	}
	return parent, func() {}, nil
}

func (d *daemon) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if d.authToken == "" {
			next(w, r)
			return
		}
		bearer := bearerToken(r.Header.Get("Authorization"))
		bearerOK := len(bearer) == len(d.authToken) && subtle.ConstantTimeCompare([]byte(bearer), []byte(d.authToken)) == 1
		headerToken := r.Header.Get("X-TinySQL-Auth")
		headerOK := len(headerToken) == len(d.authToken) && subtle.ConstantTimeCompare([]byte(headerToken), []byte(d.authToken)) == 1
		if bearerOK || headerOK {
			next(w, r)
			return
		}
		writeErrorJSON(w, http.StatusUnauthorized, "unauthorized")
	}
}

func bearerToken(header string) string {
	header = strings.TrimSpace(header)
	if len(header) < 7 || !strings.EqualFold(header[:7], "Bearer ") {
		return ""
	}
	return strings.TrimSpace(header[7:])
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, limit int64, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return fmt.Errorf("request body must contain exactly one JSON object")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErrorJSON(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{
		"success": false,
		"error":   msg,
	})
}
