// Command tinysqld is the enterprise DBMS daemon entry point.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	tinysql "github.com/SimonWaldherr/tinySQL"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (runErr error) {
	var (
		dataPath     = flag.String("data", "", "Durable database path or directory")
		storageMode  = flag.String("storage", "disk", "Storage mode: disk, json, hybrid, index, wal, advanced_wal, paged_index (immutable page store; serves tiles per record without loading the table, pair with -read-only). Not memory: this profile requires durable storage")
		tenant       = flag.String("tenant", "default", "Default tenant")
		httpAddr     = flag.String("http", "127.0.0.1:8088", "HTTP listen address; empty disables HTTP")
		authToken    = flag.String("auth", "", "Optional bearer token for API endpoints")
		allowHostIO  = flag.Bool("allow-sql-host-io", false, "Allow SQL FILE() and HTTP() to read host files and fetch URLs")
		reqTimeout   = flag.Duration("request-timeout", 30*time.Second, "Maximum SQL request duration")
		readTimeout  = flag.Duration("http-read-timeout", 10*time.Second, "HTTP read timeout")
		writeTO      = flag.Duration("http-write-timeout", 30*time.Second, "HTTP write timeout")
		shutdownTO   = flag.Duration("shutdown-timeout", 10*time.Second, "Graceful shutdown timeout")
		analytics    = flag.Bool("analytics", false, "Enable vector-cache analytics endpoint and event window")
		cacheEntries = flag.Int("vector-cache-entries", 0, "VEC_SEARCH result-cache entries (0 disables)")
		cacheBytes   = flag.Int64("vector-cache-bytes", 0, "VEC_SEARCH result-cache byte budget (0 uses 16 MiB)")
		cacheTTL     = flag.Duration("vector-cache-ttl", 30*time.Second, "VEC_SEARCH result-cache TTL once entries are enabled")
		tiles        = flag.Bool("tiles", false, "Serve tilesets over the public /tiles/{tileset}/{z}/{x}/{y} XYZ endpoint (unauthenticated)")
		check        = flag.Bool("check", false, "Open the DBMS runtime, print status, then exit")
		readOnly     = flag.Bool("read-only", false, "Open the database read-only: reject all mutations and DDL. Not supported by wal/advanced_wal, whose recovery needs write access")
	)
	flag.Parse()
	if !*allowHostIO {
		tinysql.DisableSQLHostIO()
	}
	tinysql.ConfigureVectorCache(tinysql.VectorCacheConfig{
		ResultCacheEntries: *cacheEntries,
		ResultCacheBytes:   *cacheBytes,
		ResultCacheTTL:     *cacheTTL,
		Analytics:          *analytics,
	})

	mode, err := tinysql.ParseStorageMode(*storageMode)
	if err != nil {
		return err
	}

	inst, err := tinysql.OpenEnterprise(tinysql.StorageConfig{
		Mode:     mode,
		Path:     *dataPath,
		ReadOnly: *readOnly,
	}, *tenant)
	if err != nil {
		return err
	}
	defer func() {
		if err := inst.Close(); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("close storage: %w", err))
		}
	}()

	fmt.Printf("tinySQL DBMS initialized: mode=%s storage=%s tenant=%s read_only=%v\n", inst.Mode, inst.DB.StorageMode(), inst.Tenant, *readOnly)
	fmt.Println("job scheduler: enabled")

	if *check {
		return nil
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	daemon := newDaemon(inst, daemonConfig{
		DefaultTenant:  *tenant,
		AuthToken:      *authToken,
		RequestTimeout: *reqTimeout,
		Analytics:      *analytics,
		Tiles:          *tiles,
	})
	if *httpAddr == "" {
		fmt.Println("HTTP listener disabled")
		<-ctx.Done()
		return nil
	}

	httpSrv := &http.Server{
		Addr:         *httpAddr,
		Handler:      daemon.routes(),
		ReadTimeout:  *readTimeout,
		WriteTimeout: *writeTO,
	}
	return daemon.serveHTTP(ctx, httpSrv, *shutdownTO)
}

func (d *daemon) serveHTTP(ctx context.Context, srv *http.Server, shutdownTimeout time.Duration) error {
	serveErr := make(chan error, 1)
	go func() {
		log.Printf("tinysqld HTTP listening on %s", srv.Addr)
		err := srv.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serveErr <- err
	}()

	select {
	case err := <-serveErr:
		d.ready.Store(false)
		return err
	case <-ctx.Done():
		d.ready.Store(false)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return errors.Join(err, srv.Close(), <-serveErr)
		}
		return <-serveErr
	}
}
