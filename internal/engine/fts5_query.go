package engine

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/SimonWaldherr/tinySQL/internal/ftstext"
)

// The migration tokenizer keeps short tokens and stop words. Strip combining
// accents on Latin letters, including those from decomposed input. Use Go's
// Unicode tables rather than freezing the tokenizer at Unicode 6.1.
func ftsUnicodeTokens(text string, visit func(string)) {
	ascii := true
	for i := 0; i < len(text); i++ {
		if text[i] >= 128 {
			ascii = false
			break
		}
	}
	if ascii {
		if ftsHasASCIIUpper(text) {
			text = ftsToASCIILower(text)
		}
		for i := 0; i < len(text); {
			if !ftsASCIITokenByte(text[i]) {
				i++
				continue
			}
			start := i
			for i < len(text) && ftsASCIITokenByte(text[i]) {
				i++
			}
			visit(text[start:i])
		}
		return
	}

	var buf strings.Builder
	buf.Grow(len(text))
	start := 0
	latin := false
	ftstext.Decompose(text, func(r rune) {
		switch {
		case unicode.IsLetter(r) || unicode.IsNumber(r) || unicode.Is(unicode.Co, r):
			buf.WriteRune(unicode.ToLower(r))
			latin = unicode.Is(unicode.Latin, r)
		case unicode.Is(unicode.Mn, r) && buf.Len() > start:
			if !latin {
				buf.WriteRune(r)
			}
		case buf.Len() > start:
			visit(buf.String()[start:])
			start = buf.Len()
		}
	})
	if buf.Len() > start {
		visit(buf.String()[start:])
	}
}

// A deliberately bounded subset of MATCH. Quoted tokens stay literal even
// when they spell an operator. Unsupported syntax must not broaden the query.
type fts5Expr struct {
	op           string
	words        []string
	prefix       bool
	left, right  *fts5Expr
	rows, counts []int32
	idf          float64
}

type fts5Parser struct {
	rest  string
	atoms int
}

func parseFTS5(query string) (*fts5Expr, error) {
	p := fts5Parser{rest: strings.TrimSpace(query)}
	node, err := p.parse(1, 0)
	if err == nil && p.rest != "" {
		err = fmt.Errorf("unexpected closing parenthesis")
	}
	return node, err
}

func (p *fts5Parser) next() (string, bool, error) {
	if len(p.rest) == 0 {
		return "", false, fmt.Errorf("expected term")
	}
	if p.rest[0] == '"' {
		for i := 1; i < len(p.rest); i++ {
			if p.rest[i] != '"' {
				continue
			}
			if i+1 < len(p.rest) && p.rest[i+1] == '"' {
				i++
				continue
			}
			word := strings.ReplaceAll(p.rest[1:i], `""`, `"`)
			p.rest = p.rest[i+1:]
			return word, true, nil
		}
		return "", false, fmt.Errorf("unterminated quoted term")
	}
	end := 0
	for end < len(p.rest) {
		c := p.rest[end]
		if !ftsASCIITokenByte(c) && c != '_' && c < 128 {
			break
		}
		end++
	}
	if end == 0 {
		return "", false, fmt.Errorf("expected a word or quoted term")
	}
	word := p.rest[:end]
	p.rest = p.rest[end:]
	return word, false, nil
}

func (p *fts5Parser) parse(minPrec, depth int) (*fts5Expr, error) {
	if depth > 64 || p.atoms >= 256 {
		return nil, fmt.Errorf("MATCH expression too complex")
	}
	var left *fts5Expr
	group := strings.HasPrefix(p.rest, "(")
	if group {
		p.rest = strings.TrimSpace(p.rest[1:])
		var err error
		left, err = p.parse(1, depth+1)
		if err != nil {
			return nil, err
		}
		if !strings.HasPrefix(p.rest, ")") {
			return nil, fmt.Errorf("missing closing parenthesis")
		}
		p.rest = p.rest[1:]
	} else {
		word, quoted, err := p.next()
		if err != nil {
			return nil, err
		}
		if !quoted && (word == "AND" || word == "OR" || word == "NOT") {
			return nil, fmt.Errorf("unexpected %s", word)
		}
		p.atoms++
		p.rest = strings.TrimLeftFunc(p.rest, unicode.IsSpace)
		left = &fts5Expr{prefix: strings.HasPrefix(p.rest, "*")}
		if left.prefix {
			p.rest = p.rest[1:]
		}
		ftsUnicodeTokens(word, func(s string) { left.words = append(left.words, s) })
		if len(left.words) == 0 {
			return nil, fmt.Errorf("empty term")
		}
	}
	for {
		p.rest = strings.TrimLeftFunc(p.rest, unicode.IsSpace)
		if len(p.rest) == 0 || p.rest[0] == ')' {
			return left, nil
		}
		saved := p.rest
		op, prec := "AND", 3 // implicit AND
		if p.rest[0] != '(' {
			word, quoted, err := p.next()
			if err != nil {
				return nil, err
			}
			switch {
			case !quoted && word == "OR":
				op, prec = "OR", 1
			case !quoted && word == "AND":
				prec = 2
			default:
				p.rest = saved
			}
		}
		if prec == 3 && (group || p.rest[0] == '(') {
			return nil, fmt.Errorf("expected explicit AND or OR next to a group")
		}
		if prec < minPrec {
			p.rest = saved
			return left, nil
		}
		p.rest = strings.TrimLeftFunc(p.rest, unicode.IsSpace)
		right, err := p.parse(prec+1, depth+1)
		if err != nil {
			return nil, err
		}
		left = &fts5Expr{op: op, left: left, right: right}
	}
}
