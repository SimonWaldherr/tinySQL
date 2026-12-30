// Package ftstext streams canonically decomposed runes to the FTS tokenizer.
package ftstext

//go:generate go run generate.go

type property struct {
	class, lead, trail, size uint8
	offset                   uint16
}

func lookup(r rune) property {
	page := int(r) / blockSize
	if page >= len(pages) || pages[page] == 0 {
		return property{}
	}
	return properties[codes[int(pages[page])+int(r)%blockSize]]
}

// Stream-safe NFD permits at most 30 consecutive non-starters. Only
// non-zero combining classes need buffering for canonical ordering.
const maxMarks = 30

type mark struct {
	r     rune
	class uint8
}

type stream struct {
	emit  func(rune)
	marks [maxMarks]mark
	n     int
}

func (s *stream) flush() {
	for _, m := range s.marks[:s.n] {
		s.emit(m.r)
	}
	s.n = 0
}

func (s *stream) add(r rune, class uint8) {
	if class == 0 {
		if s.n != 0 {
			s.flush()
		}
		s.emit(r)
		return
	}
	// Insertion is stable for marks of equal class.
	i := s.n
	for i > 0 && s.marks[i-1].class > class {
		s.marks[i] = s.marks[i-1]
		i--
	}
	s.marks[i] = mark{r, class}
	s.n++
}

// Decompose visits text in canonical order without allocating a normalized
// copy of the input. The tokenizer applies case and accent rules afterwards.
func Decompose(text string, emit func(rune)) {
	s := stream{emit: emit}
	nonStarters := 0
	for _, r := range text {
		if r < 0x80 {
			nonStarters = 0
			s.add(r, 0)
			continue
		}
		if r >= 0xac00 && r <= 0xd7a3 {
			// Unicode Hangul decomposition into leading consonant, vowel
			// and optional trailing consonant (19 x 21 x 28 syllables).
			index := r - 0xac00
			s.add(0x1100+index/(21*28), 0)
			emit(0x1161 + index/28%21)
			nonStarters = 1
			if tail := index % 28; tail != 0 {
				emit(0x11a7 + tail)
				nonStarters++
			}
			continue
		}
		p := lookup(r)
		if p.lead == 0 {
			nonStarters = int(p.trail)
		} else {
			if nonStarters+int(p.lead) > maxMarks {
				s.add('\u034f', 0) // combining grapheme joiner
				nonStarters = 0
			}
			nonStarters += int(p.lead)
		}
		if p.size == 0 {
			s.add(r, p.class)
			continue
		}
		start := int(p.offset)
		for _, c := range decompositions[start : start+int(p.size)] {
			s.add(c, lookup(c).class)
		}
	}
	s.flush()
}
