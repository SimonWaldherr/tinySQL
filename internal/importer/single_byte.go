package importer

import (
	"bufio"
	"unicode/utf8"
)

// All four CSV encodings share ASCII. Keep just the differences from
// Latin-1 in the high half of the byte range. Undefined Windows-1252
// bytes decode to U+FFFD, as in the previous character map.
func newSingleByteReader(src *bufio.Reader, encoding string) *singleByteReader {
	r := &singleByteReader{src: src}
	for i := range r.high {
		r.high[i] = rune(i + 0x80)
	}
	// Preserve the original decoder's handling of C1 controls. Only
	// ISO-8859-1 maps them to the corresponding Unicode code points.
	if encoding == "iso-8859-2" || encoding == "iso-8859-15" {
		for i := range 32 {
			r.high[i] = utf8.RuneError
		}
	}
	switch encoding {
	case "iso-8859-2":
		copy(r.high[0x20:], []rune{
			/* A0 */ '\u00a0', 'Ą', '˘', 'Ł', '¤', 'Ľ', 'Ś', '§',
			/* A8 */ '¨', 'Š', 'Ş', 'Ť', 'Ź', '\u00ad', 'Ž', 'Ż',
			/* B0 */ '°', 'ą', '˛', 'ł', '´', 'ľ', 'ś', 'ˇ',
			/* B8 */ '¸', 'š', 'ş', 'ť', 'ź', '˝', 'ž', 'ż',
			/* C0 */ 'Ŕ', 'Á', 'Â', 'Ă', 'Ä', 'Ĺ', 'Ć', 'Ç',
			/* C8 */ 'Č', 'É', 'Ę', 'Ë', 'Ě', 'Í', 'Î', 'Ď',
			/* D0 */ 'Đ', 'Ń', 'Ň', 'Ó', 'Ô', 'Ő', 'Ö', '×',
			/* D8 */ 'Ř', 'Ů', 'Ú', 'Ű', 'Ü', 'Ý', 'Ţ', 'ß',
			/* E0 */ 'ŕ', 'á', 'â', 'ă', 'ä', 'ĺ', 'ć', 'ç',
			/* E8 */ 'č', 'é', 'ę', 'ë', 'ě', 'í', 'î', 'ď',
			/* F0 */ 'đ', 'ń', 'ň', 'ó', 'ô', 'ő', 'ö', '÷',
			/* F8 */ 'ř', 'ů', 'ú', 'ű', 'ü', 'ý', 'ţ', '˙',
		})
	case "iso-8859-15":
		r.high[0x24], r.high[0x26], r.high[0x28] = '€', 'Š', 'š'
		r.high[0x34], r.high[0x38] = 'Ž', 'ž'
		r.high[0x3c], r.high[0x3d], r.high[0x3e] = 'Œ', 'œ', 'Ÿ'
	case "windows-1252":
		copy(r.high[:], []rune{
			/* 80 */ '€', '\ufffd', '‚', 'ƒ', '„', '…', '†', '‡',
			/* 88 */ 'ˆ', '‰', 'Š', '‹', 'Œ', '\ufffd', 'Ž', '\ufffd',
			/* 90 */ '\ufffd', '‘', '’', '“', '”', '•', '–', '—',
			/* 98 */ '˜', '™', 'š', '›', 'œ', '\ufffd', 'ž', 'Ÿ',
		})
	}
	return r
}

type singleByteReader struct {
	src     *bufio.Reader
	high    [128]rune
	tail    [utf8.UTFMax]byte
	pending int
}

func (r *singleByteReader) Read(dst []byte) (int, error) {
	n := copy(dst, r.tail[:r.pending])
	r.pending = copy(r.tail[:], r.tail[n:r.pending])
	// Return available output before trying to refill a pipe or socket.
	for n < len(dst) && (n == 0 || r.src.Buffered() > 0) {
		b, err := r.src.ReadByte()
		if err != nil {
			return n, err
		}
		if b < utf8.RuneSelf {
			dst[n] = b
			n++
			continue
		}
		ch := r.high[b-0x80]
		if len(dst)-n >= utf8.UTFMax {
			n += utf8.EncodeRune(dst[n:], ch)
			continue
		}
		size := utf8.EncodeRune(r.tail[:], ch)
		written := copy(dst[n:], r.tail[:size])
		n += written
		r.pending = copy(r.tail[:], r.tail[written:size])
	}
	return n, nil
}
