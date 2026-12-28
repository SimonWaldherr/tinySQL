package engine

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestSubscribeSQLRejectsCanceledContextBeforeParsing(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("request ended")
	cancel(cause)
	sub, err := SubscribeSQL(ctx, db, "default", "invalid SQL")
	if sub != nil {
		sub.Close()
		t.Fatal("canceled subscription started a worker")
	}
	if !errors.Is(err, cause) || db.HasChangeWatchers() {
		t.Fatalf("canceled subscription: err=%v, watching=%v", err, db.HasChangeWatchers())
	}
}

func TestSubscriptionStopsWhenTheOutputBufferIsFull(t *testing.T) {
	for _, explicitClose := range []bool{false, true} {
		name := "parent canceled"
		if explicitClose {
			name = "explicit close"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db := storage.NewDB()
				defer db.Close()
				exec := func(query string) {
					t.Helper()
					if _, err := Execute(t.Context(), db, "default", mustParse(query)); err != nil {
						t.Fatal(err)
					}
				}
				exec("CREATE TABLE events (id INT)")
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				sub, err := SubscribeSQL(ctx, db, "default", "SELECT id FROM events")
				if err != nil {
					t.Fatal(err)
				}
				defer sub.Close()
				exec("INSERT INTO events VALUES (1)")
				// Leave the initial result queued so the worker is waiting to
				// send the second result.
				synctest.Wait()
				if stats := sub.Stats(); stats.Refreshes != 2 || stats.DeliveredChanges != 1 {
					t.Fatalf("worker was not waiting to publish a change: %+v", stats)
				}

				var want error
				if explicitClose {
					sub.Close()
				} else {
					want = errors.New("upstream is shutting down")
					cancel(want)
					synctest.Wait()
				}
				if change, ok := <-sub.Changes; !ok || !change.Initial {
					t.Fatalf("initial buffered result = %+v, open = %v", change, ok)
				}
				if _, ok := <-sub.Changes; ok {
					t.Fatal("subscription delivered another result after stopping")
				}
				if err := sub.Err(); !errors.Is(err, want) || db.HasChangeWatchers() {
					t.Fatalf("stopped subscription: err=%v, want=%v, watching=%v", err, want, db.HasChangeWatchers())
				}
			})
		})
	}
}

func TestSubscribeSQLAcceptsNilContext(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { db.Close() })
	var nilContext context.Context
	sub, err := SubscribeSQL(nilContext, db, "default", "SELECT 1 AS id")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	change, ok := <-sub.Changes
	if !ok || !change.Initial || len(change.Added) != 1 || change.Added[0]["id"] != 1 {
		t.Fatalf("initial subscription result: %+v", change)
	}
	sub.Close()
	if err := sub.Err(); err != nil || db.HasChangeWatchers() {
		t.Fatalf("closed subscription: err=%v, watching=%v", err, db.HasChangeWatchers())
	}
}
