package engine

import (
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestPadValues(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	for _, tc := range []struct {
		expr string
		want any
	}{
		{"LPAD(42, '6', '0')", "000042"},
		{"RPAD('ab', 5)", "ab   "},
		{"LPAD('x', 6, '日🙂')", "日🙂日🙂日x"},
		{"RPAD('x', 4, 'éüçö')", "xéüç"},
		{"LPAD('🙂ab', 2, '.')", "🙂a"},
		{"RPAD('🙂ab', 2, '')", "🙂a"},
		{"LPAD('🙂ab', 4, '')", "🙂ab"},
		{"RPAD(42, 2, '0')", "42"},
		{"RPAD('é', -1, '.')", ""},
		{"LPAD('x', 0)", ""},
		{"LPAD('x', 0, NULL)", nil},
		{"RPAD(NULL, 4)", nil},
	} {
		if got := queryScalar(t, db, tc.expr); got != tc.want {
			t.Errorf("%s = %#v, want %#v", tc.expr, got, tc.want)
		}
	}
}

func TestPadMalformedUTF8(t *testing.T) {
	// Malformed bytes can form a valid rune across a repetition boundary.
	for _, tc := range []struct {
		input, pad string
		length     int
		want       string
	}{
		{"x", "\xff", 3, "��x"},
		{"x", "\x80\xc2", 3, "\ufffd\u0080x"},
		{"\xffab", "0", 2, "�a"},
		{"\xffab", "0", 3, "\xffab"},
	} {
		got, err := evalLpad(ExecEnv{}, []Expr{&Literal{Val: tc.input}, &Literal{Val: tc.length}, &Literal{Val: tc.pad}}, nil)
		if err != nil || got != tc.want {
			t.Errorf("LPAD(%q, %d, %q) = %q, %v, want %q", tc.input, tc.length, tc.pad, got, err, tc.want)
		}
	}
}

func TestPadSizeOverflow(t *testing.T) {
	for _, tc := range []struct {
		length int
		pad    string
	}{
		{int(^uint(0) >> 1), "0"},
		{int(^uint(0)>>1)/4 + 2, "🙂"},
	} {
		_, err := evalRpad(ExecEnv{}, []Expr{&Literal{Val: "x"}, &Literal{Val: tc.length}, &Literal{Val: tc.pad}}, nil)
		if err == nil || !strings.Contains(err.Error(), "RPAD") {
			t.Errorf("RPAD length %d with pad %q: expected size error, got %v", tc.length, tc.pad, err)
		}
	}
}

func BenchmarkPadProjection(b *testing.B) {
	db := setupPerfTable(b, 20000)
	defer db.Close()
	b.Run("ID", func(b *testing.B) {
		runBench(b, db, "SELECT LPAD(id, 12, '0') FROM t")
	})
	b.Run("Unicode", func(b *testing.B) {
		runBench(b, db, "SELECT RPAD(grp, 32, '· ') FROM t")
	})
}
