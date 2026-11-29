package driver

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
)

func TestDriverSavepointsNestedRollbackAndRelease(t *testing.T) {
	db, err := sql.Open("tinysql", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	mustExec := func(q string) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	mustExec(`CREATE TABLE sp_items (id INT PRIMARY KEY, val TEXT)`)

	// Savepoint outside a transaction must fail.
	if _, err := conn.ExecContext(ctx, `SAVEPOINT sp0`); err == nil {
		t.Fatal("expected SAVEPOINT outside transaction to fail")
	}

	mustExec(`BEGIN`)
	mustExec(`INSERT INTO sp_items VALUES (1, 'before_sp1')`)
	mustExec(`SAVEPOINT sp1`)
	mustExec(`INSERT INTO sp_items VALUES (2, 'after_sp1')`)
	mustExec(`SAVEPOINT sp2`)
	mustExec(`INSERT INTO sp_items VALUES (3, 'after_sp2')`)

	// Rollback to sp2 discards row 3 but keeps row 2 and sp2 active.
	mustExec(`ROLLBACK TO SAVEPOINT sp2`)
	var count int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM sp_items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("expected 2 rows after ROLLBACK TO sp2, got %d", count)
	}

	// Re-using sp2 after ROLLBACK TO sp2 still works.
	mustExec(`INSERT INTO sp_items VALUES (4, 'retry_sp2')`)
	mustExec(`ROLLBACK TO sp2`)
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM sp_items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("expected 2 rows after second ROLLBACK TO sp2, got %d", count)
	}

	// Rollback to sp1 discards row 2 and pops sp2.
	mustExec(`ROLLBACK TO sp1`)
	assertDiscardedSavepointsCleared(t, conn)
	if _, err := conn.ExecContext(ctx, `RELEASE sp2`); err == nil {
		t.Fatal("expected RELEASE sp2 after ROLLBACK TO sp1 to fail")
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM sp_items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected 1 row after ROLLBACK TO sp1, got %d", count)
	}

	mustExec(`INSERT INTO sp_items VALUES (5, 'kept')`)
	mustExec(`RELEASE SAVEPOINT sp1`)
	assertDiscardedSavepointsCleared(t, conn)
	mustExec(`COMMIT`)

	if err := db.QueryRow(`SELECT COUNT(*) FROM sp_items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("expected 2 committed rows, got %d", count)
	}
}

func TestSavepointRestoresLazyMaterializedViewRefresh(t *testing.T) {
	for _, useQuery := range []bool{false, true} {
		name := "Exec"
		if useQuery {
			name = "Query"
		}
		t.Run(name, func(t *testing.T) {
			db, err := sql.Open("tinysql", "mem://?tenant=savepoint_materialized_"+name)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, stmt := range []string{
				`CREATE TABLE metrics (id INT)`,
				`CREATE MATERIALIZED VIEW metric_count AS SELECT COUNT(*) AS n FROM metrics INVALIDATE ON CHANGE WITH DATA`,
				`INSERT INTO metrics VALUES (1)`,
			} {
				if _, err := db.Exec(stmt); err != nil {
					t.Fatalf("exec %q: %v", stmt, err)
				}
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.Exec(`SAVEPOINT s`); err != nil {
				t.Fatal(err)
			}
			const readView = `SELECT n FROM metric_count`
			if useQuery {
				var n int
				if err := tx.QueryRow(readView).Scan(&n); err != nil || n != 1 {
					t.Fatalf("view count = %d, %v; want 1", n, err)
				}
			} else if _, err := tx.Exec(readView); err != nil {
				t.Fatal(err)
			}
			const readStaleness = `SELECT is_stale FROM catalog.materialized_views WHERE name = 'metric_count'`
			var stale bool
			if err := tx.QueryRow(readStaleness).Scan(&stale); err != nil || stale {
				t.Fatalf("is_stale after refresh = %v, %v; want false", stale, err)
			}
			if _, err := tx.Exec(`ROLLBACK TO s`); err != nil {
				t.Fatal(err)
			}
			if err := tx.QueryRow(readStaleness).Scan(&stale); err != nil || !stale {
				t.Fatalf("is_stale after rollback = %v, %v; want true", stale, err)
			}
		})
	}
}

func assertDiscardedSavepointsCleared(t *testing.T, sqlConn *sql.Conn) {
	t.Helper()
	err := sqlConn.Raw(func(driverConn any) error {
		stack := driverConn.(*conn).savepoints
		for _, discarded := range stack[len(stack):cap(stack)] {
			if discarded.shadow != nil {
				return fmt.Errorf("discarded savepoint %q still holds a snapshot", discarded.name)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
