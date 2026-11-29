package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestCheckScriptUsesBatchBoundaries(t *testing.T) {
	const script = `-- seed
CREATE TABLE events (id INT);
CREATE TRIGGER log_event AFTER INSERT ON events BEGIN
  INSERT INTO audit VALUES ('literal; GO');
END;
GO -- next batch
INSERT INTO;

INSERT INTO events VALUES (1);
SELECT );
/* no closing delimiter`
	report := checkScript("migration.sql", script)
	if report.OK || report.Statements != 5 || len(report.Diagnostics) != 3 {
		t.Fatalf("unexpected report: %+v", report)
	}
	for i, want := range []struct{ statement, line int }{{3, 7}, {5, 10}, {0, 11}} {
		got := report.Diagnostics[i]
		if got.Statement != want.statement || got.Line != want.line {
			t.Errorf("diagnostic %d = %+v, want statement %d on line %d", i, got, want.statement, want.line)
		}
	}
}

func TestCheckScriptRejectsUnterminatedValues(t *testing.T) {
	for _, sql := range []string{"SELECT 'unterminated", `SELECT * FROM "unterminated`, "SELECT X'aa"} {
		report := checkScript("<stdin>", "SELECT 1;\n"+sql)
		if report.OK || len(report.Diagnostics) == 0 ||
			!strings.Contains(report.Diagnostics[len(report.Diagnostics)-1].Message, "unterminated") {
			t.Errorf("check %q returned %+v", sql, report)
		}
	}
}

func TestCheckScriptCountsCRAndCRLFLineBreaks(t *testing.T) {
	report := checkScript("migration.sql", "SELECT 1;\rGO\r\nINSERT INTO;\r/* unfinished")
	if len(report.Diagnostics) != 2 || report.Diagnostics[0].Line != 3 || report.Diagnostics[1].Line != 4 {
		t.Fatalf("incorrect line numbers: %+v", report)
	}
}

func TestCheckCommandJSON(t *testing.T) {
	var out bytes.Buffer
	err := runCheckUtil([]string{"-json", "-"}, strings.NewReader("DROP TABLE unknown; SELECT 1"), &out)
	if err != nil {
		t.Fatal(err)
	}
	var got scriptCheck
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !got.OK || got.Statements != 2 || got.Diagnostics == nil || len(got.Diagnostics) != 0 {
		t.Fatalf("unexpected JSON report: %s", out.String())
	}
}
