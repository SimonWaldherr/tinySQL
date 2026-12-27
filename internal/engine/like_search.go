package engine

import (
	"encoding/binary"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Shift-And packs substring alternatives into one word. Each bit represents
// one character position. A start bit is active on every step, so adjacent
// alternatives need no separator. Only the scan's local state changes.
type lowerSearch struct {
	ascii        [utf8.RuneSelf]uint64
	other        map[rune]uint64
	starts, ends uint64
	width        int
}

// add accepts a nonempty lowercase literal. Discard the search on failure.
func (m *lowerSearch) add(text string) bool {
	if text == "" {
		return false
	}
	m.starts |= uint64(1) << m.width
	for _, r := range text {
		if m.width == 64 || r == utf8.RuneError {
			return false
		}
		bit := uint64(1) << m.width
		if r < utf8.RuneSelf {
			m.ascii[r] |= bit
			if r >= 'a' && r <= 'z' {
				m.ascii[r-'a'+'A'] |= bit
			}
		} else {
			if m.other == nil {
				m.other = make(map[rune]uint64)
			}
			m.other[r] |= bit
		}
		m.width++
	}
	m.ends |= uint64(1) << (m.width - 1)
	return true
}

func (m *lowerSearch) contains(text string) bool {
	var state uint64
	for _, r := range text {
		var mask uint64
		if r < utf8.RuneSelf {
			mask = m.ascii[r]
		} else {
			r = unicode.ToLower(r)
			if r < utf8.RuneSelf {
				mask = m.ascii[r]
			} else {
				mask = m.other[r]
			}
		}
		state = (state<<1 | m.starts) & mask
		if state&m.ends != 0 {
			return true
		}
	}
	return false
}

// A group of positive ILIKE predicates on one column can share a scan.
// Restrict this to plain substring patterns. Other shapes retain their
// normal short-circuit evaluation and wildcard handling.
func bindSubstringAlternatives(columns map[string]int, left, right Expr) func([]any) (bool, error) {
	var search lowerSearch
	var ref *VarRef
	// Even a deeply nested OR tree cannot fit more than 64 nonempty
	// terms. Bound the traversal before reaching its first leaf.
	budget := 2*64 - 2
	var add func(Expr) bool
	add = func(expr Expr) bool {
		if budget == 0 {
			return false
		}
		budget--
		if b, ok := expr.(*Binary); ok {
			return b.Op == "OR" && add(b.Right) && add(b.Left)
		}
		like, ok := expr.(*LikeExpr)
		if !ok || !like.CaseInsensitive || like.Negate || like.GlobStyle || like.Escape != nil {
			return false
		}
		col, ok := like.Expr.(*VarRef)
		if !ok || ref != nil && ref.Name != col.Name {
			return false
		}
		ref = col
		lit, ok := like.Pattern.(*Literal)
		if !ok {
			return false
		}
		pat, ok := lit.Val.(string)
		if !ok || len(pat) < 3 || len(pat) > 64*utf8.UTFMax+2 || pat[0] != '%' || pat[len(pat)-1] != '%' {
			return false
		}
		term := pat[1 : len(pat)-1]
		return !strings.ContainsAny(term, "%_\\") && search.add(strings.ToLower(term))
	}
	if !add(right) || !add(left) {
		return nil
	}
	value := compileRawValue(columns, ref)
	if value == nil {
		return nil
	}
	compiled := search
	return func(row []any) (bool, error) {
		v, err := value(row)
		if err != nil || v == nil {
			return false, err
		}
		return compiled.contains(valueText(v)), nil
	}
}

// Normalized search fields often contain only lowercase ASCII. Check eight
// bytes at a time before using strings.Contains on the original text.
func isLowerASCIIText(s string) bool {
	for len(s) >= 8 {
		x := binary.LittleEndian.Uint64([]byte(s[:8]))
		// For ASCII bytes adding 63 sets the high bit at 'A', adding 37
		// sets it just past 'Z'. Neither addition can carry into another
		// byte unless the input already has a high bit, which also rejects it.
		upper := (x + 0x3f3f3f3f3f3f3f3f) &^ (x + 0x2525252525252525)
		if (x|upper)&0x8080808080808080 != 0 {
			return false
		}
		s = s[8:]
	}
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf || s[i] >= 'A' && s[i] <= 'Z' {
			return false
		}
	}
	return true
}
