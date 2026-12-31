package mbfile

import (
	"encoding/hex"
	"errors"
	"math"
	"strconv"
	"strings"
)

var errUnsupported = errors.New("sqlite: unsupported table or index layout")

type table struct {
	schema
	cols            []Column
	alias           int // INTEGER PRIMARY KEY rowid alias, -1 if absent
	withoutRowID    bool
	order           []int // physical field -> declared column
	defaults        []value
	real, nonBinary []bool
	constraints     []constraint
}

type constraint struct {
	primary   bool
	names     []string
	desc      uint8
	nonBinary bool
}

func (t *table) column(name string) int {
	for i, col := range t.cols {
		if strings.EqualFold(name, col.Name) {
			return i
		}
	}
	return -1
}

func (t *table) field(name string) int {
	for i, col := range t.order {
		if strings.EqualFold(name, t.cols[col].Name) {
			return i
		}
	}
	return -1
}

// Tokenize only the small subset of SQLite DDL needed to identify stored
// columns and keys. No SQL or expressions from sqlite_schema are executed.
func tokens(sql string) ([]string, error) {
	var out []string
	for len(sql) > 0 {
		if len(out) >= 65536 {
			return nil, errUnsupported
		}
		c := sql[0]
		n := 1
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f':
			sql = sql[1:]
			continue
		case strings.HasPrefix(sql, "--"):
			_, sql, _ = strings.Cut(sql, "\n")
			continue
		case strings.HasPrefix(sql, "/*"):
			_, tail, ok := strings.Cut(sql[2:], "*/")
			if !ok {
				return nil, errUnsupported
			}
			sql = tail
			continue
		case c == '[' || c == '"' || c == '\'' || c == 96:
			end := c
			if c == '[' {
				end = ']'
			}
			for {
				i := strings.IndexByte(sql[n:], end)
				if i < 0 {
					return nil, errUnsupported
				}
				n += i + 1
				if end == ']' || n == len(sql) || sql[n] != end {
					break
				}
				n++
			}
		case c == '(' || c == ')' || c == ',' || c == '/' || c == '-':
		default:
			for n < len(sql) && !strings.ContainsRune(" \t\n\r\f(),'\x60\"[/-", rune(sql[n])) {
				n++
			}
		}
		out = append(out, sql[:n])
		sql = sql[n:]
	}
	return out, nil
}

func unquote(s string) string {
	switch s[0] {
	case '[':
		return s[1 : len(s)-1]
	case '"', '\'', 96:
		return strings.ReplaceAll(s[1:len(s)-1], s[:1]+s[:1], s[:1])
	}
	return s
}

// terms splits one parenthesized list at top-level commas.
func terms(toks []string) ([][]string, []string, error) {
	if len(toks) == 0 || toks[0] != "(" {
		return nil, nil, errUnsupported
	}
	var list [][]string
	start, depth := 1, 1
	for i := 1; i < len(toks); i++ {
		switch toks[i] {
		case "(":
			depth++
		case ")", ",":
			if depth == 1 {
				if i == start {
					return nil, nil, errUnsupported
				}
				list = append(list, toks[start:i])
				start = i + 1
				if toks[i] == ")" {
					return list, toks[start:], nil
				}
			}
			if toks[i] == ")" {
				depth--
			}
		}
	}
	return nil, nil, errUnsupported
}

func keyColumns(list [][]string) (constraint, error) {
	var key constraint
	for i, part := range list {
		key.names = append(key.names, unquote(part[0]))
		q := part[1:]
		if len(q) >= 2 && strings.EqualFold(q[0], "collate") {
			if !strings.EqualFold(unquote(q[1]), "binary") {
				key.nonBinary = true
			}
			q = q[2:]
		}
		if len(q) == 1 && strings.EqualFold(q[0], "desc") {
			key.desc |= 1 << i
		} else if len(q) > 1 || (len(q) == 1 && !strings.EqualFold(q[0], "asc")) {
			return key, errUnsupported
		}
	}
	return key, nil
}

func parseTable(s schema) (*table, error) {
	toks, err := tokens(s.sql)
	if err != nil || len(toks) < 4 || !strings.EqualFold(toks[0], "create") || !strings.EqualFold(toks[1], "table") {
		return nil, errUnsupported
	}
	defs, tail, err := terms(toks[3:])
	if err != nil || len(defs) > 4096 {
		return nil, errUnsupported
	}
	t := &table{schema: s, alias: -1}
	for i, token := range tail {
		if strings.EqualFold(token, "without") && i+1 < len(tail) && strings.EqualFold(tail[i+1], "rowid") {
			t.withoutRowID = true
		}
	}
	for _, def := range defs {
		if strings.EqualFold(def[0], "constraint") {
			if len(def) < 3 {
				return nil, errUnsupported
			}
			def = def[2:]
		}
		switch strings.ToUpper(def[0]) {
		case "FOREIGN", "CHECK":
		case "UNIQUE", "PRIMARY":
			pk := strings.EqualFold(def[0], "primary")
			def = def[1:]
			if pk && len(def) > 0 && strings.EqualFold(def[0], "key") {
				def = def[1:]
			}
			parts, _, err := terms(def)
			if err != nil {
				return nil, err
			}
			key, err := keyColumns(parts)
			if err != nil {
				return nil, err
			}
			key.primary = pk
			t.constraints = append(t.constraints, key)
		default:
			if err := t.addColumn(def); err != nil {
				return nil, err
			}
		}
	}
	if len(t.cols) == 0 {
		return nil, errUnsupported
	}
	for _, key := range t.constraints {
		if !key.primary {
			continue
		}
		for i, name := range key.names {
			pos := t.column(name)
			if pos < 0 || t.cols[pos].PK != 0 {
				return nil, errUnsupported
			}
			t.cols[pos].PK = i + 1
			if t.withoutRowID {
				t.order = append(t.order, pos)
			}
			if !t.withoutRowID && len(key.names) == 1 && strings.EqualFold(t.cols[pos].Type, "integer") && t.alias != -2 {
				t.alias = pos
			}
		}
	}
	if t.withoutRowID && len(t.order) == 0 {
		return nil, errUnsupported
	}
	for i, c := range t.cols {
		if !t.withoutRowID || c.PK == 0 {
			t.order = append(t.order, i)
		}
	}
	return t, nil
}

func (t *table) addColumn(def []string) error {
	col := Column{Name: unquote(def[0])}
	end := len(def)
	depth := 0
	var fallback value
	var nonBinary bool
	for i := 1; i < len(def); i++ {
		if def[i] == "(" {
			depth++
			continue
		}
		if def[i] == ")" {
			depth--
			continue
		}
		if depth != 0 {
			continue
		}
		switch strings.ToUpper(def[i]) {
		case "PRIMARY":
			k := constraint{primary: true, names: []string{col.Name}}
			if i+2 < len(def) && strings.EqualFold(def[i+2], "desc") {
				k.desc = 1
				// SQLite's inline INTEGER PRIMARY KEY DESC is not an alias.
				t.alias = -2
			}
			t.constraints = append(t.constraints, k)
		case "UNIQUE":
			t.constraints = append(t.constraints, constraint{names: []string{col.Name}})
		case "COLLATE":
			if i+1 >= len(def) {
				return errUnsupported
			}
			nonBinary = !strings.EqualFold(unquote(def[i+1]), "binary")
		case "DEFAULT":
			fallback = literal(def[i+1:])
		case "GENERATED", "AS":
			return errUnsupported
		case "NOT", "NULL", "CHECK", "REFERENCES", "CONSTRAINT":
		default:
			continue
		}
		end = min(end, i)
	}
	var decl strings.Builder
	for i, token := range def[1:end] {
		if i > 0 && token != "(" && token != ")" && token != "," && def[i] != "(" {
			decl.WriteByte(' ')
		}
		decl.WriteString(unquote(token))
	}
	col.Type = decl.String()
	upper := strings.ToUpper(col.Type)
	real := !strings.Contains(upper, "INT") && (strings.Contains(upper, "REAL") || strings.Contains(upper, "FLOA") || strings.Contains(upper, "DOUB"))
	t.cols = append(t.cols, col)
	t.defaults = append(t.defaults, fallback)
	t.real = append(t.real, real)
	t.nonBinary = append(t.nonBinary, nonBinary)
	return nil
}

// Only constant defaults can be used to extend short records.
func literal(q []string) value {
	for len(q) > 0 && q[0] == "(" {
		q = q[1:]
	}
	if len(q) == 0 {
		return value{kind: '?'}
	}
	s := q[0]
	if s[0] == '\'' || s[0] == '"' {
		return value{kind: 't', b: []byte(unquote(s))}
	}
	switch strings.ToUpper(s) {
	case "NULL":
		return value{}
	case "TRUE":
		return integer(1)
	case "FALSE":
		return integer(0)
	case "X":
		if len(q) > 1 && q[1][0] == '\'' {
			if b, err := hex.DecodeString(unquote(q[1])); err == nil {
				return value{kind: 'b', b: b}
			}
		}
	case "-", "+":
		if len(q) > 1 {
			s += q[1]
		}
	}
	if v, err := strconv.ParseInt(s, 10, 64); err == nil {
		return integer(v)
	}
	if v, err := strconv.ParseFloat(s, 64); err == nil {
		return value{kind: 'f', i: int64(math.Float64bits(v))}
	}
	return value{kind: '?'}
}
