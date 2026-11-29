package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

// serve owns the database and listeners for both primary and replica runs.
func (s *server) serve(httpAddr, grpcAddr string, minTLSVersion uint16, replicate func(context.Context)) (err error) {
	s.ready.Store(false)
	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	var (
		httpSrv  *http.Server
		httpDone <-chan struct{}
		grpcSrv  *grpc.Server
		workers  sync.WaitGroup
	)
	defer func() {
		s.beginShutdown()
		stopSignals()
		shutdownErr := shutdownRunServers(httpSrv, grpcSrv)
		if httpDone != nil {
			<-httpDone
		}
		workers.Wait()
		if closeErr := s.closeDatabase(); closeErr != nil {
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("close db: %w", closeErr))
		}
		if shutdownErr != nil {
			err = errors.Join(err, shutdownErr)
		}
	}()

	encoding.RegisterCodec(jsonCodec{})
	encoding.RegisterCodec(protobufCodec{})
	warnIfUnauthenticatedAndExposed(s.authToken, httpAddr, grpcAddr)
	// Each listener can report one error, even while the other is starting.
	serveErrors := make(chan error, 2)
	httpSrv, httpDone, err = startHTTPServer(s, httpAddr, minTLSVersion, serveErrors)
	if err != nil {
		return err
	}
	grpcSrv, _, err = startGRPCServer(s, s.db, grpcAddr, minTLSVersion, serveErrors)
	if err != nil {
		return err
	}
	if ctx.Err() == nil {
		s.ready.Store(true)
		if replicate != nil {
			workers.Go(func() { replicate(s.drainCtx) })
		}
	}

	select {
	case err := <-serveErrors:
		return err
	case <-ctx.Done():
		log.Printf("shutting down: %v", context.Cause(ctx))
		return nil
	}
}
