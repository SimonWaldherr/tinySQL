package fourengines

import (
	"fmt"
	"strings"
	"testing"
)

func TestPlans(t *testing.T) {
	for _, e := range engines() {
		t.Run(e.name, func(t *testing.T) {
			db := e.open(t)
			seedFacts(t, db, e)
			prefix := "EXPLAIN QUERY PLAN "
			switch e.name {
			case "tinySQL":
				prefix = "EXPLAIN ANALYZE "
			case "MariaDB":
				prefix = "EXPLAIN "
			}
			queries := []struct {
				name, sql string
				args      []any
			}{
				{"Group64", groupQuery, nil},
				{"Join256", joinQuery, []any{1792, 2048}},
			}
			for _, query := range queries {
				rows, err := db.Query(prefix+query.sql, query.args...)
				if err != nil {
					t.Fatalf("%s: %v", query.name, err)
				}
				columns, err := rows.Columns()
				if err != nil {
					_ = rows.Close()
					t.Fatal(err)
				}
				t.Log(query.name, strings.Join(columns, " | "))
				values, dest := make([]any, len(columns)), make([]any, len(columns))
				for i := range dest {
					dest[i] = &values[i]
				}
				for rows.Next() {
					if err := rows.Scan(dest...); err != nil {
						_ = rows.Close()
						t.Fatal(err)
					}
					var parts []string
					for _, value := range values {
						if bytes, ok := value.([]byte); ok {
							value = string(bytes)
						}
						parts = append(parts, fmt.Sprint(value))
					}
					t.Log(strings.Join(parts, " | "))
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
