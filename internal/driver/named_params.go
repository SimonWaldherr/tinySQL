package driver

import (
	"database/sql/driver"
	"fmt"
	"strconv"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/sqlbind"
)

type namedParameters struct {
	names []string
	slots map[string]int
}

// Rewrite named parameters to numbered ones so repeated names share an
// argument and use the same prepared AST and text binder as positional SQL.
func rewriteNamedParameters(query string) (string, *namedParameters, error) {
	for rest := query; ; {
		i := strings.IndexByte(rest, ':')
		if i < 0 {
			return query, nil, nil
		}
		rest = rest[i+1:]
		if len(rest) > 0 && parameterLetter(rest[0]) {
			break
		}
	}

	var named *namedParameters
	var out strings.Builder
	last := 0
	hasPositional := false
	for i := 0; i < len(query); {
		if end := sqlbind.SkipOpaque(query, i); end > i {
			i = end
			continue
		}
		ch := query[i]
		if ch == '?' || (ch == ':' || ch == '$') && i+1 < len(query) && parameterDigit(query[i+1]) {
			hasPositional = true
		}
		if ch == ':' && i+1 < len(query) && query[i+1] == ':' {
			i += 2
			continue
		}
		if ch != ':' || i+1 >= len(query) || !parameterLetter(query[i+1]) {
			i++
			continue
		}
		end := i + 2
		for end < len(query) && (parameterLetter(query[end]) || parameterDigit(query[end]) || query[end] == '_') {
			end++
		}
		if named == nil {
			named = &namedParameters{slots: make(map[string]int)}
			out.Grow(len(query))
		}
		name := query[i+1 : end]
		slot, exists := named.slots[name]
		if !exists {
			slot = len(named.names)
			named.slots[name] = slot
			named.names = append(named.names, name)
		}
		out.WriteString(query[last:i])
		out.WriteByte('$')
		out.WriteString(strconv.Itoa(slot + 1))
		i, last = end, end
	}
	if named == nil {
		return query, nil, nil
	}
	if hasPositional {
		return "", nil, fmt.Errorf("tinysql: cannot mix named and positional placeholders")
	}
	out.WriteString(query[last:])
	return out.String(), named, nil
}

func parameterLetter(ch byte) bool {
	return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z'
}

func parameterDigit(ch byte) bool { return ch >= '0' && ch <= '9' }

func bindNamedParameters(query string, args []driver.NamedValue) (string, []driver.NamedValue, error) {
	query, named, err := rewriteNamedParameters(query)
	if err != nil {
		return "", nil, err
	}
	args, err = named.order(args)
	return query, args, err
}

func (p *namedParameters) order(args []driver.NamedValue) ([]driver.NamedValue, error) {
	if p == nil {
		for _, arg := range args {
			if arg.Name != "" {
				return nil, fmt.Errorf("tinysql: named parameter %q requires a matching :name placeholder", arg.Name)
			}
		}
		return args, nil
	}
	if len(args) == len(p.names) {
		inOrder := true
		for i, arg := range args {
			if arg.Name != p.names[i] {
				inOrder = false
				break
			}
		}
		if inOrder {
			// Both binders read values by slice position. Reuse the
			// supplied slice once every name matches its slot.
			return args, nil
		}
	}
	ordered := make([]driver.NamedValue, len(p.names))
	for _, arg := range args {
		if arg.Name == "" {
			return nil, fmt.Errorf("tinysql: named placeholders require named parameters")
		}
		slot, ok := p.slots[arg.Name]
		if !ok {
			return nil, fmt.Errorf("tinysql: unused named parameter %q", arg.Name)
		}
		if ordered[slot].Ordinal != 0 {
			return nil, fmt.Errorf("tinysql: more than one argument for named parameter %q", arg.Name)
		}
		ordered[slot] = driver.NamedValue{Ordinal: slot + 1, Value: arg.Value}
	}
	for i, arg := range ordered {
		if arg.Ordinal == 0 {
			return nil, fmt.Errorf("tinysql: missing named parameter %q", p.names[i])
		}
	}
	return ordered, nil
}
