package engine

import (
	"math"
	"reflect"
	"strings"
	"testing"
)

func BenchmarkDocumentText(b *testing.B) {
	text := strings.Repeat("map north east river ", 25000)
	b.Run("WordCount", func(b *testing.B) {
		call := &FuncCall{Args: []Expr{&Literal{Val: text}}}
		for b.Loop() {
			n, err := evalTextWordCount(ExecEnv{}, call, nil)
			if err != nil || n != 100000 {
				b.Fatalf("count %v: %v", n, err)
			}
		}
	})
	b.Run("Chunks", func(b *testing.B) {
		for b.Loop() {
			if len(textChunkByWords(text, 100, 20)) != 1250 {
				b.Fatal("unexpected chunk count")
			}
		}
	})
	for _, query := range []string{"north", "missing", "delta"} {
		b.Run("Snippet/"+query, func(b *testing.B) {
			call := &FuncCall{Args: []Expr{&Literal{Val: text + "delta"}, &Literal{Val: query}}}
			for b.Loop() {
				if _, err := evalFTSSnippet(ExecEnv{}, call, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDocumentWordWindows(t *testing.T) {
	for _, text := range []string{"", " \t\n", "one", "one two three four five six seven eight", "  Äpfel\u00a0und\nBirnen\t猫  ", "a\xff b"} {
		words := strings.Fields(text)
		if got := countWords(text); got != len(words) {
			t.Fatalf("countWords(%q) = %d, want %d", text, got, len(words))
		}
		for size := 1; size <= len(words)+2; size++ {
			for overlap := 0; overlap < size; overlap++ {
				var want []Row
				for start := 0; start < len(words); start += size - overlap {
					end := min(start+size, len(words))
					want = append(want, Row{"chunk_index": len(want), "chunk_text": strings.Join(words[start:end], " "), "start_pos": start, "end_pos": end})
					if end == len(words) {
						break
					}
				}
				if got := textChunkByWords(text, size, overlap); !reflect.DeepEqual(got, want) {
					t.Fatalf("chunks(%q,%d,%d) = %v, want %v", text, size, overlap, got, want)
				}
			}
		}
	}
}

func TestFTSSnippetWindow(t *testing.T) {
	for _, tc := range []struct {
		text string
		size int
		want string
	}{
		{"", 1, ""},
		{"  red blue ", 2, "red blue"},
		{"red blue green", 2, "red blue…"},
		{"hit red blue", 3, "[hit] red blue…"},
		{"red hit blue", 3, "…red [hit] blue…"},
		{"red hit blue hit green", 4, "red [hit] blue [hit]…"},
		{"red blue green hit", 1, "…[hit]…"},
		{"one two three four five six seven hit", 4, "…six seven [hit]"},
		{"one two three four five six seven hit hit nine ten", 5, "…six seven [hit] [hit] nine…"},
		{"one\t two\u00a0hit\n猫", math.MaxInt, "one two [hit] 猫"},
	} {
		opts := ftsSnippetOpts{before: "[", after: "]", ellipsis: "…", maxTokens: tc.size}
		got := ftsSnippetWindow(tc.text, opts, func(w string) bool { return w == "hit" })
		if got != tc.want {
			t.Errorf("snippet(%q,%d) = %q, want %q", tc.text, tc.size, got, tc.want)
		}
	}
}
