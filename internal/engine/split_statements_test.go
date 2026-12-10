package engine

import (
	"reflect"
	"strings"
	"testing"
)

func TestSplitStatements(t *testing.T) {
	cases := []struct {
		name   string
		script string
		want   []string
	}{
		{"empty", " ;; \n", nil},
		{"simple", "SELECT 1; SELECT 2", []string{"SELECT 1", "SELECT 2"}},
		{"trailing semicolon", "SELECT 1;\n", []string{"SELECT 1"}},
		{"string", "INSERT INTO t VALUES ('a;b'); SELECT 'it''s;'", []string{"INSERT INTO t VALUES ('a;b')", "SELECT 'it''s;'"}},
		{"identifier and blob", `SELECT "a;b", X'3b' FROM t; SELECT 2`, []string{`SELECT "a;b", X'3b' FROM t`, "SELECT 2"}},
		{"comments", "-- lead; comment\nSELECT 1 /* ; */; -- tail;\nSELECT 2", []string{"SELECT 1 /* ; */", "SELECT 2"}},
		{"unclosed trailing comment", "SELECT 1; /* previous result is still part of the script", []string{"SELECT 1"}},
		{"transaction", "BEGIN; INSERT INTO t VALUES (1); COMMIT;", []string{"BEGIN", "INSERT INTO t VALUES (1)", "COMMIT"}},
		{"GO batches", "BEGIN\r\ngO -- next batch\r\nINSERT INTO t VALUES (1);\nCOMMIT\nGO", []string{"BEGIN", "INSERT INTO t VALUES (1)", "COMMIT"}},
		{"GO inside SQL", "SELECT (\ngo\n), 'hello\nGO\nworld',\n\"GO\"\nFROM t;\nGO", []string{"SELECT (\ngo\n), 'hello\nGO\nworld',\n\"GO\"\nFROM t"}},
		{"GO inside trigger", "CREATE TRIGGER t BEGIN INSERT INTO audit SELECT\ngo\nFROM src; END\nGO\nSELECT 1", []string{"CREATE TRIGGER t BEGIN INSERT INTO audit SELECT\ngo\nFROM src; END", "SELECT 1"}},
		{
			"trigger body",
			"CREATE TRIGGER trg AFTER INSERT ON t BEGIN UPDATE c SET n = CASE WHEN NEW.id > 0 THEN 1 ELSE 0 END; DELETE FROM d; END; SELECT 1",
			[]string{"CREATE TRIGGER trg AFTER INSERT ON t BEGIN UPDATE c SET n = CASE WHEN NEW.id > 0 THEN 1 ELSE 0 END; DELETE FROM d; END", "SELECT 1"},
		},
		{
			"temp trigger",
			"create temp trigger x after insert on t for each row begin insert into a values (1); end;select 2",
			[]string{"create temp trigger x after insert on t for each row begin insert into a values (1); end", "select 2"},
		},
		{"case outside trigger", "SELECT CASE WHEN 1 THEN 2 END; SELECT 3", []string{"SELECT CASE WHEN 1 THEN 2 END", "SELECT 3"}},
		{"unicode", "SELECT 'Grüße 🦊;'; SELECT 'ok'", []string{"SELECT 'Grüße 🦊;'", "SELECT 'ok'"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := SplitStatements(tc.script); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("SplitStatements(%q)\n got %#v\nwant %#v", tc.script, got, tc.want)
			}
		})
	}
}

func TestSplitStatementsParseEachTriggerStatement(t *testing.T) {
	script := `CREATE TABLE src (id INT); CREATE TABLE audit (id INT);
CREATE TRIGGER copy AFTER INSERT ON src FOR EACH ROW BEGIN
  INSERT INTO audit VALUES (CASE WHEN NEW.id > 0 THEN NEW.id ELSE 0 END);
END;`
	statements := SplitStatements(script)
	if len(statements) != 3 {
		t.Fatalf("got %d statements: %#v", len(statements), statements)
	}
	for _, statement := range statements {
		if _, err := NewParser(statement).ParseStatement(); err != nil {
			t.Fatalf("%q: %v", statement, err)
		}
	}
}

func TestStatementComplete(t *testing.T) {
	for script, want := range map[string]bool{
		"":                     false,
		"   ":                  false,
		"SELECT 1":             false,
		"SELECT 1;":            true,
		"SELECT 1; -- done":    true,
		"SELECT 1; /* open":    false,
		"SELECT 1; /* done */": true,
		"SELECT 1;\nSELECT 2":  false,
		"SELECT 'a;":           false,
		"SELECT 'a;';":         true,
		`SELECT "x;`:           false,
		"-- don't\nSELECT 1;":  true,
		"/* ; */":              false,
		"CREATE TRIGGER t AFTER INSERT ON x BEGIN INSERT INTO y VALUES (1);":      false,
		"CREATE TRIGGER t AFTER INSERT ON x BEGIN INSERT INTO y VALUES (1); END":  false,
		"CREATE TRIGGER t AFTER INSERT ON x BEGIN INSERT INTO y VALUES (1); END;": true,
		"BEGIN;":                  true,
		"BEGIN\nGO -- next batch": true,
		"SELECT 1\nGO\nSELECT 2":  false,
		"GO":                      false,
	} {
		if got := StatementComplete(script); got != want {
			t.Errorf("StatementComplete(%q) = %v, want %v", script, got, want)
		}
	}
}

func FuzzSplitStatements(f *testing.F) {
	for _, seed := range []string{"SELECT 1; SELECT 2", "'a;b';", "CREATE TRIGGER t BEGIN x; END;", "/* ; */ --;\n;"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, script string) {
		for _, statement := range SplitStatements(script) {
			if statement == "" {
				t.Fatal("empty statement")
			}
		}
	})
}

func FuzzStatementInput(f *testing.F) {
	for _, seed := range []string{
		"SELECT 1;\nSELECT 2\nGO -- end\nSELECT 3",
		"SELECT 1; /* still open;\n comment ;\n*/\nSELECT 2;",
		"SELECT 'literal;\nGO; ''quote''\nclosed';\nSELECT \"a;\n\"\"b\";",
		"SELECT X'00;\n01\n02';\rGO",
		"CREATE TRIGGER t BEGIN\nSELECT CASE WHEN x THEN y END;\nGO\nEND;",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, script string) {
		var input StatementInput
		var reference strings.Builder
		for line := range strings.SplitSeq(script, "\n") {
			reference.WriteString(line)
			reference.WriteByte('\n')
			var want string
			if StatementComplete(reference.String()) {
				want = reference.String()
				reference.Reset()
			}
			if got := input.AppendLine(line); got != want || input.Len() != reference.Len() {
				t.Fatalf("after %q: completed %q (want %q), pending %d bytes (want %d)", line, got, want, input.Len(), reference.Len())
			}
		}
		input.Reset()
		if got := input.AppendLine("SELECT 1;"); got != "SELECT 1;\n" {
			t.Fatalf("after reset: got %q", got)
		}
	})
}
