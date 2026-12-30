package ftstext

import (
	"strings"
	"testing"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

func checkNFD(t *testing.T, text string) {
	t.Helper()
	var got strings.Builder
	Decompose(text, func(r rune) { got.WriteRune(r) })
	// Decode malformed UTF-8 as Go runes first. Otherwise a truncated
	// sequence can hide the next valid character from the reference.
	want := norm.NFD.String(string([]rune(text)))
	if got.String() != want {
		t.Fatalf("NFD(%+q) = %+q, want %+q", text, got.String(), want)
	}
}

func TestDecompose(t *testing.T) {
	if norm.Version != unicodeVersion {
		t.Fatal("Unicode version changed, run go generate ./internal/ftstext")
	}
	// Check every scalar, including unmapped codepoints and Hangul.
	for r := rune(0); r <= utf8.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		text := string(r)
		p := lookup(r)
		if p.class != norm.NFD.PropertiesString(text).CCC() {
			t.Fatalf("wrong combining class for %U", r)
		}
		if p == (property{}) && (r < 0xac00 || r > 0xd7a3) && norm.NFD.IsNormalString(text) {
			continue
		}
		checkNFD(t, text)
		if p != (property{}) {
			// A maximal run before or after a decomposition must still fit
			// the fixed buffer, including two-mark expansions such as U+0344.
			checkNFD(t, strings.Repeat(text, 64))
			checkNFD(t, strings.Repeat("\u0301", maxMarks)+text)
			checkNFD(t, strings.Repeat("\u0301", 29)+text+strings.Repeat("\u0323", 31))
		}
	}
}

func FuzzDecompose(f *testing.F) {
	for _, s := range []string{"Hôtel e\u0301 Straße", "가 한글 東京", "α\u0300\u0323\u0301", "\xf2\u0344", string([]byte{0xff, 0x80}), strings.Repeat("\u0344", 31)} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) { checkNFD(t, s) })
}
