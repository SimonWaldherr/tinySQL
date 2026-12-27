package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	tsql "github.com/SimonWaldherr/tinySQL"
)

// Run the files from the demo index through the CLI's batch executor.
func runSQLDemo(t *testing.T, name string) string {
	t.Helper()
	script, err := os.ReadFile(filepath.Join("..", "..", "demos", "sql", name))
	if err != nil {
		t.Fatal(err)
	}
	db := tsql.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	var out bytes.Buffer
	cfg := &Config{Tenant: "default", Mode: ModeCSV, Header: true}
	if _, err := execute(t.Context(), db, cfg, string(script), &out); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return out.String()
}

func TestSQLDemos(t *testing.T) {
	index, err := os.ReadFile(filepath.Join("..", "..", "demos", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	docs := strings.ReplaceAll(string(index), "\r\n", "\n")
	for _, tc := range []struct{ file, want string }{
		{"viewport.sql", `id,name,category,meters
20,Water Station,refill,111
10,Water Garden,fountain,334
15,Water Park,refill,334
`},
		{"retrieval.sql", `hit_rank,id,title
1,3,Trail map
2,4,Trail markers
`},
	} {
		t.Run(tc.file, func(t *testing.T) {
			if !strings.Contains(docs, "```csv\n"+tc.want+"```") {
				t.Errorf("missing expected CSV in demos/README.md for %s", tc.file)
			}
			if got := runSQLDemo(t, tc.file); got != tc.want {
				t.Fatalf("got:\n%swant:\n%s", got, tc.want)
			}
		})
	}

	t.Run("showcase.sql", func(t *testing.T) {
		// The showcase also prints the current time and scheduler metadata.
		got := runSQLDemo(t, "showcase.sql")
		for _, want := range []string{
			"customer_id,total\n1,10\n2,7\n",
			"paid_customer_totals_mv,orders,TABLE\n",
			"id,amount\n2,120\n",
			"JOB,refresh_paid_totals,ENABLED,",
			"MATERIALIZED_VIEW,paid_customer_totals_mv,FRESH,2,false,",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("missing %q in output:\n%s", want, got)
			}
		}
	})
}
