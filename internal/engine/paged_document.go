package engine

import "strings"

func documentFieldArgs(e Expr) (*VarRef, *Literal, bool) {
	call, ok := e.(*FuncCall)
	if !ok || (call.Name != "JSON_GET" && call.Name != "JSON_EXTRACT") ||
		len(call.Args) != 2 || call.Distinct || call.Star || call.Filter != nil || call.Over != nil {
		return nil, nil, false
	}
	column, _ := call.Args[0].(*VarRef)
	path, _ := call.Args[1].(*Literal)
	return column, path, column != nil && path != nil
}

// When the key index has done all filtering and ordering, a single field
// projection is the only consumer of the document. Bind the path afresh
// and pair the decoder with a private copy of the projection. An escaped
// string or unsupported encoding still takes the ordinary evaluator.
func (list *pagedKeyList) projectDocumentField(plan *simpleSelectPlan) {
	if len(plan.projs) != 1 || plan.projs[0].value == nil {
		return
	}
	p := plan.projs[0]
	ref, literal, ok := documentFieldArgs(p.expr)
	if !ok {
		return
	}
	column, ok := plan.colIndex[strings.ToLower(ref.Name)]
	path, _ := literal.Val.(string)
	if !ok || !plan.table.Cols[column].StrictJSON || path == "" {
		return
	}
	parts := cachedJSONPath(path)
	if len(parts) == 0 {
		return
	}

	type field struct{ value any }
	list.scan.DecodeJSON = func(text string) (any, bool) {
		s := fastJSON{b: text}
		s.skipSpace()
		value, ok := s.readField(parts, 0)
		s.skipSpace()
		if !ok || s.i != len(text) {
			return nil, false
		}
		return field{value}, true
	}
	full := p.value
	p.value = func(row []any) (any, error) {
		if v, ok := row[column].(field); ok {
			return v.value, nil
		}
		return full(row)
	}
	plan.projs = []simpleProjection{p}
}

// readField validates the whole value, including branches outside the path.
// A nil path skips a subtree. A non-nil empty path decodes the chosen value.
func (s *fastJSON) readField(parts []pathPart, depth int) (any, bool) {
	return s.scanField(parts, depth, nil)
}

// An existence check validates the selected subtree without materializing it.
// The presence flag distinguishes a matching null from a missing field.
func (s *fastJSON) scanField(parts []pathPart, depth int, present *bool) (any, bool) {
	if depth > fastJSONMaxDepth || s.i >= len(s.b) {
		return nil, false
	}
	if parts != nil && len(parts) == 0 {
		if present == nil {
			return s.value(depth)
		}
		*present = true
		parts = nil
	}
	open := s.b[s.i]
	if open != '{' && open != '[' {
		if open == '"' {
			_, ok := s.rawString()
			return nil, ok
		}
		_, ok := s.value(depth)
		return nil, ok
	}
	closeByte := byte('}')
	index := -1
	if open == '[' {
		closeByte = ']'
		if len(parts) > 0 {
			if n, ok := arrayIndex(parts[0]); ok {
				index = n
			}
		}
	}
	s.i++
	s.skipSpace()
	if s.i < len(s.b) && s.b[s.i] == closeByte {
		s.i++
		return nil, true
	}
	var result any
	for i := 0; ; i++ {
		match := i == index
		if open == '{' {
			if s.i >= len(s.b) || s.b[s.i] != '"' {
				return nil, false
			}
			key, ok := s.rawString()
			if !ok {
				return nil, false
			}
			match = len(parts) > 0 && key == parts[0].key
			s.skipSpace()
			if s.i >= len(s.b) || s.b[s.i] != ':' {
				return nil, false
			}
			s.i++
			s.skipSpace()
		}
		var child []pathPart
		if match {
			child = parts[1:]
			if present != nil {
				*present = false // A later duplicate replaces the entire previous subtree.
			}
		}
		v, ok := s.scanField(child, depth+1, present)
		if !ok {
			return nil, false
		}
		if match {
			result = v // The last occurrence of a duplicate key wins.
		}
		s.skipSpace()
		if s.i >= len(s.b) {
			return nil, false
		}
		c := s.b[s.i]
		s.i++
		if c == closeByte {
			return result, true
		}
		if c != ',' {
			return nil, false
		}
		s.skipSpace()
	}
}
