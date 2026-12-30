package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type blockingSchedulerExecutor struct {
	started chan struct{}
	release chan struct{}
}

func (e *blockingSchedulerExecutor) ExecuteSQL(context.Context, string) (interface{}, error) {
	close(e.started)
	<-e.release // deliberately ignore cancellation to exercise bounded shutdown
	return nil, nil
}

func TestSchedulerShutdownTimeoutAndRestart(t *testing.T) {
	db := NewDB()
	t.Cleanup(func() { db.Close() })
	executor := &blockingSchedulerExecutor{started: make(chan struct{}), release: make(chan struct{})}
	s := NewScheduler(db, executor)
	t.Cleanup(s.Stop)
	job := &CatalogJob{Name: "blocked", SQLText: "SELECT 1", ScheduleType: "ONCE"}
	if _, err := s.SubmitJob(job); err != nil {
		t.Fatal(err)
	}
	defer close(executor.release)
	<-executor.started
	s.mu.RLock()
	done := s.workDone
	s.mu.RUnlock()
	s.stopWithTimeout(time.Millisecond)
	select {
	case <-done:
		t.Fatal("timed-out shutdown reported unfinished work as complete")
	default:
	}
	if err := s.Start(); err == nil {
		t.Fatal("restart accepted an unfinished shutdown generation")
	}
	// Let the original worker exit before starting the next generation.
	executor.release <- struct{}{}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("last worker did not signal completion after shutdown timed out")
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	s.Stop()
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.pending != 0 || s.workers != 0 || len(s.active) != 0 {
		t.Fatalf("restart retained work: pending=%d, workers=%d, active=%d", s.pending, s.workers, len(s.active))
	}
}

func TestSchedulerCompletionGenerationIsRenewed(t *testing.T) {
	db := NewDB()
	t.Cleanup(func() { db.Close() })
	s := NewScheduler(db, nil)
	t.Cleanup(s.Stop)
	job := &CatalogJob{Name: "generation", SQLText: "SELECT 1", ScheduleType: "ONCE"}
	previous := s.workDone
	for i := 0; i < 3; i++ {
		if _, err := s.SubmitJob(job); err != nil {
			t.Fatal(err)
		}
		s.mu.RLock()
		done := s.workDone
		s.mu.RUnlock()
		if done == previous {
			t.Fatal("new work reused a completed generation")
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("admitted job did not complete")
		}
		previous = done
	}
}

func TestSchedulerShutdownBoundsCronCallbackDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := NewDB()
		defer db.Close()
		s := NewScheduler(db, nil)
		defer s.Stop()

		started, release := make(chan struct{}), make(chan struct{})
		releaseCallback := sync.OnceFunc(func() { close(release) })
		defer releaseCallback()
		if err := s.UpsertJob(&CatalogJob{Name: "blocked", SQLText: "SELECT 1", ScheduleType: "CRON", CronExpr: "@every 1m", Enabled: true}); err != nil {
			t.Fatal(err)
		}
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		s.cronEntries["blocked"].run = func() {
			close(started)
			<-release
		}
		done := s.workDone
		s.mu.Unlock()
		<-started

		const timeout = time.Second
		start := time.Now()
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			s.stopWithTimeout(timeout)
		}()
		select {
		case <-stopped:
			if elapsed := time.Since(start); elapsed != timeout {
				t.Fatalf("stop took %v, want %v with a blocked callback", elapsed, timeout)
			}
		case <-time.After(2 * timeout):
			t.Fatal("stop waited past its timeout for the cron callback")
		}
		if err := s.Start(); err == nil {
			t.Fatal("restart accepted a live cron callback from the preceding generation")
		}
		releaseCallback()
		<-done
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
	})
}

type schedulerExecutorFunc func(context.Context, string) (any, error)

func (f schedulerExecutorFunc) ExecuteSQL(ctx context.Context, sql string) (any, error) {
	return f(ctx, sql)
}

func TestSchedulerReplacementExecutorPreservesRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := NewDB()
		defer db.Close()
		oldAttempts, newAttempts := make(chan JobRunInfo, 2), make(chan JobRunInfo, 2)
		release := make(chan struct{}, 1)
		oldExecutor := schedulerExecutorFunc(func(ctx context.Context, sql string) (any, error) {
			info, _ := JobRunFromContext(ctx)
			oldAttempts <- info
			if info.Attempt == 1 {
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return nil, errors.New("retry")
			}
			return nil, nil
		})
		if err := db.StartJobScheduler(oldExecutor); err != nil {
			t.Fatal(err)
		}
		s := db.JobScheduler()
		oldRun, err := s.SubmitJob(&CatalogJob{Name: "old", SQLText: "SELECT 1", MaxAttempts: 2, RetryDelayMs: 1})
		if err != nil {
			t.Fatal(err)
		}
		<-oldAttempts

		newExecutor := schedulerExecutorFunc(func(ctx context.Context, sql string) (any, error) {
			info, _ := JobRunFromContext(ctx)
			newAttempts <- info
			return nil, nil
		})
		if err := db.StartJobScheduler(newExecutor); err != nil {
			t.Fatal(err)
		}
		newRun, err := s.SubmitJob(&CatalogJob{Name: "new", SQLText: "SELECT 2"})
		if err != nil {
			t.Fatal(err)
		}
		release <- struct{}{}

		select {
		case info := <-oldAttempts:
			if info.RunID != oldRun || info.Attempt != 2 {
				t.Fatalf("old executor received %+v", info)
			}
		case <-time.After(time.Second):
			t.Fatal("retry did not stay on the original executor")
		}
		select {
		case info := <-newAttempts:
			if info.RunID != newRun || info.Attempt != 1 {
				t.Fatalf("replacement executor received %+v", info)
			}
		case <-time.After(time.Second):
			t.Fatal("new run did not use the replacement executor")
		}
	})
}
