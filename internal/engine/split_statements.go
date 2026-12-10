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

// StatementInput collects lines in an interactive shell. Its zero value is
// ready to use. It must not be copied after the first AppendLine call.
type StatementInput struct {
	buf        strings.Builder
	boundaries statementBoundaries
	pos        int
	open       byte // first byte of an unfinished comment or literal
}

func (s *StatementInput) Len() int { return s.buf.Len() }

func (s *StatementInput) Reset() { *s = StatementInput{} }

// AppendLine returns and clears the buffered script when its last statement
// completes. Each check starts at the end of the last one.
func (s *StatementInput) AppendLine(line string) string {
	s.buf.WriteString(line)
	s.buf.WriteByte('\n')
	// Look for a terminator or the end of a trailing block comment. A carriage
	// return can precede a GO separator within a bufio.Scanner line.
	if !strings.ContainsAny(line, ";\r") && !strings.Contains(line, "*/") {
		trimmed := strings.TrimSpace(line)
		if len(trimmed) < 2 || !strings.EqualFold(trimmed[:2], "GO") {
			return ""
		}
	}
	script := s.buf.String()
	lx := lexer{s: script, pos: s.pos, boundariesOnly: true}
	if s.open != 0 {
		end := statementContinuationEnd(script[s.pos:], s.open)
		if end < 0 {
			s.pos = len(script)
			return ""
		}
		s.open = 0
		lx.pos += end
	}
	s.boundaries.scan(&lx, nil)
	s.pos = lx.pos
	if lx.scriptIssue != nil {
		// Lines are separated by '\n', so a quote pair or comment closer
		// cannot straddle the saved position.
		s.open = script[lx.scriptIssue.Offset]
		return ""
	}
	if !s.boundaries.finished || s.boundaries.tokens != 0 {
		return ""
	}
	s.Reset()
	return script
}

// statementContinuationEnd skips the remainder of an open token. Its first
// part was already lexed, including its contribution to statement boundaries.
func statementContinuationEnd(s string, open byte) int {
	switch open {
	case '/':
		if end := strings.Index(s, "*/"); end >= 0 {
			return end + 2
		}
	case 'X', 'x':
		if end := strings.IndexByte(s, '\''); end >= 0 {
			return end + 1
		}
	default:
		end, _ := scanQuotedEnd(s, 0, open)
		if end < len(s) {
			return end + 1
		}
	}
	return -1
}

// scanStatements optionally visits SQL text and reports whether the input
// ends after at least one complete statement.
func scanStatements(script string, visit func(string, int) bool) (complete bool, issue *ScriptIssue) {
	lx := lexer{s: script, boundariesOnly: true}
	var boundaries statementBoundaries
	if !boundaries.scan(&lx, visit) {
		return false, nil
	}
	if visit != nil && boundaries.tokens != 0 {
		if statement := strings.TrimSpace(script[boundaries.start:]); statement != "" {
			visit(statement, boundaries.start)
		}
	}
	return boundaries.finished && boundaries.tokens == 0 && lx.scriptIssue == nil, lx.scriptIssue
}

type statementBoundaries struct {
	start    int // byte offset of the current statement's first token
	tokens   int // tokens seen in the current statement
	create   bool
	trigger  bool
	depth    int // BEGIN/CASE nesting inside a trigger body
	parens   int
	finished bool
}

// scan advances the statement boundaries and reports false if the visitor stops.
func (s *statementBoundaries) scan(lx *lexer, visit func(string, int) bool) bool {
	for {
		tok := lx.nextToken()
		if tok.Typ == tEOF {
			return true
		}
		isSemicolon := tok.Typ == tSymbol && tok.Val == ";"
		isGo := s.depth == 0 && s.parens == 0 && tok.Typ == tIdent && lx.pos-tok.Pos == 2 &&
			strings.EqualFold(tok.Val, "GO") && isGOBatchLine(lx.s, tok.Pos, lx.pos)
		if s.depth == 0 && (isSemicolon || isGo) {
			if s.tokens != 0 {
				s.finished = true
				if visit != nil && !visit(strings.TrimSpace(lx.s[s.start:tok.Pos]), s.start) {
					return false
				}
			}
			s.tokens, s.parens, s.create, s.trigger = 0, 0, false, false
			continue
		}
		if s.tokens == 0 {
			s.start = tok.Pos
		}
		if tok.Typ == tSymbol {
			switch tok.Val {
			case "(":
				s.parens++
			case ")":
				s.parens = max(0, s.parens-1)
			}
		}
		s.tokens++
		if tok.Typ != tIdent || tok.Val == "" {
			continue
		}
		switch {
		case s.tokens == 1:
			s.create = lx.canonicalKeyword(tok.Val) == "CREATE"
		case s.create && !s.trigger && s.tokens <= 5:
			// CREATE [OR REPLACE] [TEMP] TRIGGER
			s.trigger = lx.canonicalKeyword(tok.Val) == "TRIGGER"
		case s.trigger:
			switch lx.canonicalKeyword(tok.Val) {
			case "BEGIN":
				s.depth++
			case "CASE":
				if s.depth > 0 {
					s.depth++
				}
			case "END":
				if s.depth > 0 {
					s.depth--
				}
			}
		}
	}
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
