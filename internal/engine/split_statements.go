package engine

import "strings"

// SplitStatements splits a SQL script into its statements with the engine's
// own lexer, so semicolons inside string and BLOB literals, quoted identifiers
// and comments never end a statement. CREATE TRIGGER bodies stay intact:
// semicolons between BEGIN and its matching END (including CASE ... END
// expressions inside the body) belong to the trigger.
// An unquoted GO on its own line is also a script separator. It may be
// followed by a line comment.
//
// Statements are returned without their terminating semicolon and without
// surrounding whitespace. Leading comments before a statement are dropped;
// empty statements are skipped. Splitting never validates syntax: each
// returned statement is parsed and reported individually by its executor.
func SplitStatements(script string) []string {
	var statements []string
	VisitStatements(script, func(statement string) bool {
		statements = append(statements, statement)
		return true
	})
	return statements
}

// VisitStatements walks the same trimmed statements as SplitStatements.
// Returning false from visit stops scanning at that statement.
func VisitStatements(script string, visit func(string) bool) {
	if visit == nil {
		return
	}
	scanStatements(script, func(statement string, _ int) bool { return visit(statement) })
}

// ScriptIssue identifies an open comment or quoted value at end of input.
type ScriptIssue struct {
	Offset  int
	Message string
}

// VisitStatementsAt walks the same statements with their starting byte offsets.
// It reports an unterminated comment or quoted value when it reaches EOF.
func VisitStatementsAt(script string, visit func(statement string, offset int) bool) *ScriptIssue {
	_, issue := scanStatements(script, visit)
	return issue
}

// StatementComplete reports whether script ends with a complete statement:
// its last statement ends with a semicolon or a GO line, outside string
// literals, quoted identifiers, comments and CREATE TRIGGER bodies. It is the
// equivalent of SQLite's sqlite3_complete and lets interactive shells decide
// when buffered input is ready to execute. Syntax is not validated.
func StatementComplete(script string) bool {
	complete, _ := scanStatements(script, nil)
	return complete
}

// AppendStatementLine appends a line to an incomplete REPL buffer. It resets
// the buffer and returns the script once the final statement is complete.
func AppendStatementLine(buf *strings.Builder, line string) string {
	buf.WriteString(line)
	buf.WriteByte('\n')
	// Look for a terminator or the end of a trailing block comment. A carriage
	// return can precede a GO separator within a bufio.Scanner line.
	if !strings.ContainsAny(line, ";\r") && !strings.Contains(line, "*/") {
		trimmed := strings.TrimSpace(line)
		if len(trimmed) < 2 || !strings.EqualFold(trimmed[:2], "GO") {
			return ""
		}
	}
	script := buf.String()
	if !StatementComplete(script) {
		return ""
	}
	buf.Reset()
	return script
}

// scanStatements optionally visits SQL text and reports whether the input
// ends after at least one complete statement.
func scanStatements(script string, visit func(string, int) bool) (complete bool, issue *ScriptIssue) {
	lx := lexer{s: script, boundariesOnly: true}
	var (
		start    = -1 // byte offset of the current statement's first token
		tokens   int  // tokens seen in the current statement
		create   bool // statement starts with CREATE
		trigger  bool // statement is CREATE [...] TRIGGER
		depth    int  // BEGIN/CASE nesting inside a trigger body
		parens   int
		finished bool
	)
	for {
		tok := lx.nextToken()
		if tok.Typ == tEOF {
			break
		}
		isSemicolon := tok.Typ == tSymbol && tok.Val == ";"
		isGo := depth == 0 && parens == 0 && tok.Typ == tIdent && lx.pos-tok.Pos == 2 &&
			strings.EqualFold(tok.Val, "GO") && isGOBatchLine(script, tok.Pos, lx.pos)
		if depth == 0 && (isSemicolon || isGo) {
			if start >= 0 {
				finished = true
				if visit != nil && !visit(strings.TrimSpace(script[start:tok.Pos]), start) {
					return false, nil
				}
			}
			start, tokens, parens, create, trigger = -1, 0, 0, false, false
			continue
		}
		if start < 0 {
			start = tok.Pos
		}
		if tok.Typ == tSymbol {
			switch tok.Val {
			case "(":
				parens++
			case ")":
				parens = max(0, parens-1)
			}
		}
		tokens++
		if tok.Typ != tIdent || tok.Val == "" {
			continue
		}
		switch {
		case tokens == 1:
			create = lx.canonicalKeyword(tok.Val) == "CREATE"
		case create && !trigger && tokens <= 5:
			// CREATE [OR REPLACE] [TEMP] TRIGGER
			trigger = lx.canonicalKeyword(tok.Val) == "TRIGGER"
		case trigger:
			switch lx.canonicalKeyword(tok.Val) {
			case "BEGIN":
				depth++
			case "CASE":
				if depth > 0 {
					depth++
				}
			case "END":
				if depth > 0 {
					depth--
				}
			}
		}
	}
	if visit != nil && start >= 0 {
		if statement := strings.TrimSpace(script[start:]); statement != "" {
			visit(statement, start)
		}
	}
	return finished && start < 0 && lx.scriptIssue == nil, lx.scriptIssue
}

func isGOBatchLine(script string, start, end int) bool {
	lineStart := strings.LastIndexAny(script[:start], "\r\n") + 1
	if strings.TrimSpace(script[lineStart:start]) != "" {
		return false
	}
	after := script[end:]
	if newline := strings.IndexAny(after, "\r\n"); newline >= 0 {
		after = after[:newline]
	}
	after = strings.TrimSpace(after)
	return after == "" || strings.HasPrefix(after, "--")
}
