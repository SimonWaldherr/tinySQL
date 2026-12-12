package engine

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"hash"
	"hash/fnv"
	"strings"
	"testing"
)

func BenchmarkHashEncoding(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{{"64B", 64}, {"1MiB", 1 << 20}} {
		text := strings.Repeat("x", tc.size)
		var value any = text
		var encoded any = base64.StdEncoding.EncodeToString([]byte(text))
		hexArgs := []Expr{&Literal{Val: hex.EncodeToString([]byte(text))}}
		base64Args := []Expr{&Literal{Val: encoded}}
		for _, alg := range []string{"md5", "sha1", "sha256", "sha512", "fnv", "unhex", "base64decode", "blobdecode"} {
			b.Run(tc.name+"/"+alg, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					var err error
					switch alg {
					case "unhex":
						blobBenchmarkResult, err = evalUnhex(ExecEnv{}, hexArgs, nil)
					case "base64decode":
						blobBenchmarkResult, err = evalBase64Decode(ExecEnv{}, base64Args, nil)
					case "blobdecode":
						blobBenchmarkResult, err = blobFromBase64Value(encoded)
					default:
						blobBenchmarkResult, err = hashValue(alg, value)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestHashBytesAndText(t *testing.T) {
	algorithms := map[string]func() hash.Hash{"md5": md5.New, "sha1": sha1.New, "sha256": sha256.New, "sha512": sha512.New, "fnv": func() hash.Hash { return fnv.New64a() }}
	for _, size := range []int{0, 1, 63, 64, 1023, 1024, 1025, 4096, 65539} {
		text := strings.Repeat("x\x00é\xff", size/5+1)[:size]
		for name, newHash := range algorithms {
			h := newHash()
			h.Write([]byte(text))
			want := hex.EncodeToString(h.Sum(nil))
			for _, input := range []any{text, []byte(text)} {
				got, err := hashValue(name, input)
				if err != nil || got != want {
					t.Fatalf("%s(%T, %d bytes) = %v, %v; want %s", name, input, size, got, err, want)
				}
			}
		}
	}
}

func TestDecodeTextBoundaries(t *testing.T) {
	for _, n := range []int{0, 1, 2, 511, 512, 767, 768, 769, 1024, 1025, 4097} {
		raw := strings.Repeat("\x00\xffz", n/3+1)[:n]
		encoded := base64.StdEncoding.EncodeToString([]byte(raw))
		mid := len(encoded) / 2
		for _, input := range []string{encoded, encoded[:mid] + "\r\n" + encoded[mid:], encoded + "!", encoded + "a===", encoded[:mid] + "!" + encoded[mid:]} {
			want, refErr := base64.StdEncoding.DecodeString(input)
			got, err := evalBase64Decode(ExecEnv{}, []Expr{&Literal{Val: input}}, nil)
			if refErr != nil {
				if err == nil || err.Error() != fmt.Sprintf("BASE64_DECODE: %v", refErr) {
					t.Fatalf("base64 length %d: %v, want %v", len(input), err, refErr)
				}
			} else if err != nil || got != string(want) {
				t.Fatalf("base64 length %d: %v", len(input), err)
			}
		}
		digits := hex.EncodeToString([]byte(raw))
		for _, input := range []string{digits, "A" + digits, "Z" + digits, digits + "zz"} {
			got, err := evalUnhex(ExecEnv{}, []Expr{&Literal{Val: input}}, nil)
			if len(input)%2 != 0 {
				input = "0" + input
			}
			want, refErr := hex.DecodeString(input)
			if refErr != nil {
				if err == nil || err.Error() != "UNHEX: invalid hex string" {
					t.Fatalf("unhex length %d: %v", len(input), err)
				}
			} else if err != nil || got != string(want) {
				t.Fatalf("unhex length %d: %v", len(input), err)
			}
		}
	}
}
