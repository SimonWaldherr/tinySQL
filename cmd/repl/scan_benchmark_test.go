package main

import (
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

func BenchmarkREPLMultilineInsert(b *testing.B) {
	for _, count := range []int{1, 2000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			lines := make([]string, 0, count+1)
			if count == 1 {
				lines = append(lines, "INSERT INTO log VALUES (1, 'entry');")
			} else {
				lines = append(lines, "INSERT INTO log VALUES")
				for i := range count - 1 {
					lines = append(lines, fmt.Sprintf("(%d, 'log entry'),", i))
				}
				lines = append(lines, "(2000, 'log entry');")
			}
			b.ReportAllocs()
			for b.Loop() {
				var buf engine.StatementInput
				for i, line := range lines {
					got := appendREPLLine(&buf, line)
					if (i == len(lines)-1 && len(got) != 1) || (i < len(lines)-1 && len(got) != 0) {
						b.Fatalf("line %d returned %d statements", i, len(got))
					}
				}
			}
		})
	}
}

func BenchmarkREPLMultilineTrigger(b *testing.B) {
	lines := []string{"CREATE TRIGGER copy AFTER INSERT ON src BEGIN"}
	for i := 0; i < 1000; i++ {
		lines = append(lines, "INSERT INTO audit VALUES (CASE WHEN NEW.id > 0 THEN NEW.id ELSE 0 END);")
	}
	lines = append(lines, "END;")
	b.ReportAllocs()
	for b.Loop() {
		var buf engine.StatementInput
		for i, line := range lines {
			if got := appendREPLLine(&buf, line); (len(got) == 1) != (i == len(lines)-1) {
				b.Fatalf("line %d returned %d statements", i, len(got))
			}
		}
	}
}

func replBenchmarkDB(b *testing.B) *sql.DB {
	b.Helper()
	db, err := sql.Open("tinysql", "mem://?tenant=default")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec("CREATE TABLE repl_scan (id INT, label TEXT, payload BLOB)"); err != nil {
		b.Fatal(err)
	}
	values := make([]string, 1024)
	for i := range values {
		values[i] = fmt.Sprintf("(%d,'row%d',X'000102')", i, i)
	}
	if _, err := db.Exec("INSERT INTO repl_scan VALUES " + strings.Join(values, ",")); err != nil {
		b.Fatal(err)
	}
	return db
}

func BenchmarkREPLReadRows(b *testing.B) {
	db := replBenchmarkDB(b)
	b.ReportAllocs()
	for b.Loop() {
		rows, err := db.Query("SELECT id,label,payload FROM repl_scan")
		if err != nil {
			b.Fatal(err)
		}
		cols, err := rows.Columns()
		if err != nil {
			rows.Close()
			b.Fatal(err)
		}
		out, err := rowsToSlice(rows, cols)
		rows.Close()
		if err != nil || len(out) != 1024 {
			b.Fatalf("rows: %d / %v", len(out), err)
		}
	}
}

func BenchmarkREPLRenderTable(b *testing.B) {
	db := replBenchmarkDB(b)
	device, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = device.Close() })
	for _, format := range []string{"table", "markdown"} {
		b.Run(format, func(b *testing.B) {
			previous := os.Stdout
			os.Stdout = device
			b.Cleanup(func() { os.Stdout = previous })
			b.ReportAllocs()
			for b.Loop() {
				rows, err := db.Query("SELECT id,label,payload FROM repl_scan")
				if err != nil {
					b.Fatal(err)
				}
				cols, err := rows.Columns()
				if err != nil {
					_ = rows.Close()
					b.Fatal(err)
				}
				printRows(rows, cols, format)
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
