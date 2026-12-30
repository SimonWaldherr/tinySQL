package storage

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestCronNext(t *testing.T) {
	for _, tc := range []struct {
		expr, zone, after, want string
	}{
		{"1/7 */15 7-22 ? jan,Feb mon-fri", "", "2026-01-02T22:45:57Z", "2026-01-05T07:00:01Z"},
		{"0 0 0 13 * Fri", "", "2026-01-09T00:00:00Z", "2026-01-13T00:00:00Z"},
		{"0 0 0 13 * Fri", "", "2026-01-13T00:00:00Z", "2026-01-16T00:00:00Z"},
		{"0 0 0 29 FEB *", "", "2024-02-29T00:00:00Z", "2028-02-29T00:00:00Z"},
		{"0 0 0 31 FEB *", "", "2024-02-29T00:00:00Z", "0001-01-01T00:00:00Z"},
		{"@every 1500ms", "", "2026-01-01T01:02:03.456Z", "2026-01-01T01:02:04Z"},
		{"@every 1ms", "", "2026-01-01T01:02:03Z", "2026-01-01T01:02:04Z"},
		{"@weekly", "", "2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"},
		{"TZ=Asia/Kathmandu @midnight", "UTC", "2026-01-01T00:00:00Z", "2026-01-01T18:15:00Z"},
		{"0 30 2 * * *", "Europe/Berlin", "2026-03-29T00:00:00Z", "2026-03-30T00:30:00Z"},
		{"0 30 2 * * *", "Europe/Berlin", "2026-10-25T00:30:00Z", "2026-10-25T01:30:00Z"},
		// The first Sunday in October is 23.5 hours long on Lord Howe Island.
		{"CRON_TZ=Australia/Lord_Howe */7 3 19 31 10 0", "UTC", "2025-01-01T00:00:00Z", "2025-10-05T08:03:00Z"},
	} {
		s, err := parseCron(tc.expr, tc.zone)
		if err != nil {
			t.Fatalf("%q: %v", tc.expr, err)
		}
		after, err := time.Parse(time.RFC3339, tc.after)
		if err != nil {
			t.Fatal(err)
		}
		if got := s.Next(after).Format(time.RFC3339Nano); got != tc.want {
			t.Errorf("%q in %q after %s: got %s, want %s", tc.expr, tc.zone, tc.after, got, tc.want)
		}
	}
}

func TestCronInvalidExpressions(t *testing.T) {
	for _, expr := range []string{
		"* * * * *", "60 * * * * *", "*/0 * * * * *", "* * 21-7 * * *",
		"1,,2 * * * * *", "* * * 0 * *", "* * * * MAR-JAN *", "* * * * * 7",
		"@every soon", "TZ=UTC", "TZ= @weekly", "CRON_TZ=Bad/Zone @daily",
	} {
		if _, err := parseCron(expr, ""); err == nil {
			t.Errorf("accepted %q", expr)
		}
	}
}

func TestSchedulerCronTimerReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := NewDB()
		defer db.Close()
		exec := &schedulerTestExecutor{}
		s := NewScheduler(db, exec)
		defer s.Stop()
		job := &CatalogJob{Name: "tick", SQLText: "SELECT 1", ScheduleType: "CRON", Enabled: true}
		schedule := func(expr string) {
			t.Helper()
			job.CronExpr = expr
			if err := s.UpsertJob(job); err != nil {
				t.Fatal(err)
			}
		}
		check := func(elapsed time.Duration, want int) {
			t.Helper()
			time.Sleep(elapsed)
			synctest.Wait()
			if got := exec.callCount(); got != want {
				t.Fatalf("got %d calls, want %d", got, want)
			}
		}
		schedule("* * * * * *")
		check(time.Second, 0)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		check(time.Second, 1)
		schedule("@every 3s")
		check(time.Second, 1)
		check(2*time.Second, 2)
		check(3*time.Second, 3)
		s.Stop()
		check(3*time.Second, 3)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		check(3*time.Second, 4)
		if err := s.RemoveJob(job.Name); err != nil {
			t.Fatal(err)
		}
		check(3*time.Second, 4)
	})
}
