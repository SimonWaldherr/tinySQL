package main

import (
	"context"
	"database/sql"
	"fmt"
	"iter"
	"math/big"
	"os"
	"strings"

	tinysql "github.com/SimonWaldherr/tinySQL"
)

func exportExternalQuery(ctx context.Context, db *tinysql.DB, tenant string, stmt tinysql.Statement, extDB *sql.DB, driver, target string, createTable bool) (int, error) {
	if driver != "sqlite" {
		result, err := tinysql.Execute(ctx, db, tenant, stmt)
		if err != nil {
			return 0, fmt.Errorf("execute error: %w", err)
		}
		if result == nil || len(result.Rows) == 0 {
			return 0, nil
		}
		count, err := exportToExternalContext(ctx, extDB, driver, result, target, createTable)
		if err != nil {
			return count, fmt.Errorf("export error: %w", err)
		}
		return count, nil
	}

	stream, err := tinysql.ExecuteStream(ctx, db, tenant, stmt)
	if err != nil {
		return 0, fmt.Errorf("execute error: %w", err)
	}
	defer stream.Close()
	if !stream.Next() {
		// An empty query has never created the export target.
		if err := stream.Err(); err != nil {
			return 0, fmt.Errorf("execute error: %w", err)
		}
		return 0, nil
	}
	var sourceErr error
	count, err := exportSQLiteRows(ctx, extDB, target, stream.Cols, createTable, func(yield func(tinysql.Row, error) bool) {
		for {
			row := stream.Row()
			more := yield(row, nil)
			stream.ReleaseRow(row)
			if !more {
				return
			}
			if !stream.Next() {
				break
			}
		}
		if sourceErr = stream.Err(); sourceErr != nil {
			yield(nil, sourceErr)
		}
	})
	if sourceErr != nil {
		return count, fmt.Errorf("execute error: %w", sourceErr)
	}
	if err != nil {
		return count, fmt.Errorf("export error: %w", err)
	}
	return count, nil
}

func exportSQLiteRows(ctx context.Context, db *sql.DB, table string, cols []string, createTable bool, rows iter.Seq2[tinysql.Row, error]) (int, error) {
	const (
		maxRows       = 64
		maxParameters = 999
		batchBytes    = 1 << 20
	)
	if len(cols) == 0 {
		return 0, fmt.Errorf("SQLite export requires at least one column")
	}
	// The variable budget fits older SQLite defaults. Wider rows still use
	// the single-row statement supported by the target connection.
	batchRows := min(maxRows, max(1, maxParameters/len(cols)))
	keys := make([]string, len(cols))
	quotedCols := make([]string, len(cols))
	for i, col := range cols {
		keys[i] = strings.ToLower(col)
		quotedCols[i] = quoteIdentifier("sqlite", col)
	}
	prefix := "INSERT INTO " + quoteIdentifier("sqlite", table) + " (" + strings.Join(quotedCols, ", ") + ") VALUES "
	placeholders := "(?" + strings.Repeat(", ?", len(cols)-1) + ")"
	statement := func(n int) string { return prefix + placeholders + strings.Repeat(", "+placeholders, n-1) }

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()
	if createTable {
		if _, err := tx.ExecContext(ctx, buildExternalCreateTable("sqlite", table, cols)); err != nil {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			fmt.Fprintf(os.Stderr, "Note: CREATE TABLE skipped (%v)\n", err)
		}
	}

	var full, partial *sql.Stmt
	defer func() {
		if full != nil {
			full.Close()
		}
		if partial != nil {
			partial.Close()
		}
	}()
	var partialRows, count, pendingBytes int
	args := make([]any, 0, batchRows*len(cols))
	flush := func() error {
		n := len(args) / len(cols)
		if n == 0 {
			return nil
		}
		stmt := &full
		if n != batchRows {
			stmt = &partial
			if partial != nil && partialRows != n {
				partial.Close()
				partial = nil
			}
			partialRows = n
		}
		if *stmt == nil {
			prepared, err := tx.PrepareContext(ctx, statement(n))
			if err != nil {
				return fmt.Errorf("failed to prepare insert: %w", err)
			}
			*stmt = prepared
		}
		if _, err := (*stmt).ExecContext(ctx, args...); err != nil {
			return fmt.Errorf("insert failed in rows %d–%d (transaction rolled back): %w", count+1, count+n, err)
		}
		count += n
		clear(args)
		args = args[:0]
		pendingBytes = 0
		return nil
	}
	for row, err := range rows {
		if err != nil {
			return 0, fmt.Errorf("read export rows (transaction rolled back): %w", err)
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		for _, key := range keys {
			value := sqliteMigrationValue(row[key])
			switch cell := value.(type) {
			case string:
				pendingBytes += len(cell)
			case []byte:
				pendingBytes += len(cell)
			}
			args = append(args, value)
		}
		if len(args) == cap(args) || pendingBytes >= batchBytes {
			if err := flush(); err != nil {
				return 0, err
			}
		}
	}
	if err := flush(); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit failed: %w", err)
	}
	return count, nil
}

func sqliteMigrationValue(value any) any {
	var decimal *big.Rat
	switch cell := value.(type) {
	case big.Rat:
		decimal = &cell
	case *big.Rat:
		decimal = cell
	default:
		return value
	}
	if decimal == nil {
		return nil
	}
	// database/sql accepts text, not big.Rat. Preserve precision for
	// TEXT columns without passing through a binary float.
	if precision, exact := decimal.FloatPrec(); exact {
		return decimal.FloatString(precision)
	}
	return decimal.RatString()
}
