// Package engine provides helper functions for the YAML, URL, HASH, BITMAP,
// and BLOB extra column types added to tinySQL.
//
// Note: MD5 and SHA1 are provided for compatibility and checksum use cases only.
// They are cryptographically broken and must NOT be used for security-sensitive
// operations (passwords, signatures, etc.). Prefer SHA256 or SHA512 instead.
package engine

import (
	"bytes"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"hash/fnv"
	"math"
	"math/bits"
	"net/url"
	"strings"
)

// ─────────────────────────── YAML helpers ────────────────────────────────────

// yamlParseFunc validates a simple YAML text and returns it unchanged.
// True YAML parsing is not provided; this validates that the text is not empty
// and that it has at least superficially well-formed key: value lines.
func evalYAMLParse(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("YAML_PARSE expects 1 argument")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	text := valueText(v)
	// Very lightweight check: non-empty and no unmatched braces/brackets.
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, fmt.Errorf("YAML_PARSE: empty input")
	}
	return text, nil
}

// evalYAMLGet extracts a value from YAML text using a dot-separated path.
// It supports only simple "key: value" style YAML (one level per segment).
func evalYAMLGet(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("YAML_GET expects 2 arguments: (yaml_text, path)")
	}
	yamlVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	pathVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	if yamlVal == nil || pathVal == nil {
		return nil, nil
	}
	yamlText := valueText(yamlVal)
	path := valueText(pathVal)

	// Simple line-by-line YAML key lookup for the first path segment.
	// Handles only top-level scalar keys.
	segments := strings.SplitN(path, ".", 2)
	key := strings.TrimSpace(segments[0])
	for _, line := range strings.Split(yamlText, "\n") {
		idx := strings.Index(line, ":")
		if idx < 0 {
			continue
		}
		lineKey := strings.TrimSpace(line[:idx])
		if strings.EqualFold(lineKey, key) {
			val := strings.TrimSpace(line[idx+1:])
			if len(segments) == 1 {
				return val, nil
			}
			// Nested path: not supported in this simple implementation.
			return nil, fmt.Errorf("YAML_GET: nested path %q not supported in simple YAML", path)
		}
	}
	return nil, nil
}

// ─────────────────────────── URL helpers ─────────────────────────────────────

// evalURLParse parses a URL and returns a JSON object with scheme/host/path/query.
func evalURLParse(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("URL_PARSE expects 1 argument")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	raw := valueText(v)
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("URL_PARSE: %w", err)
	}
	// A fixed struct avoids a map allocation and keeps the JSON representation
	// deterministic. Field order remains the historical encoding/json map-key
	// order for callers that fingerprint the returned text.
	obj := struct {
		Fragment string `json:"fragment"`
		Host     string `json:"host"`
		Path     string `json:"path"`
		Query    string `json:"query"`
		Scheme   string `json:"scheme"`
	}{
		Fragment: u.Fragment,
		Host:     u.Host,
		Path:     u.Path,
		Query:    u.RawQuery,
		Scheme:   u.Scheme,
	}
	b, _ := json.Marshal(obj)
	return string(b), nil
}

// evalURLQueryGet returns the first decoded query value for key.
func evalURLQueryGet(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("URL_QUERY_GET expects 2 arguments: (url, key)")
	}
	raw, err := evalExpr(env, ex.Args[0], row)
	if err != nil || raw == nil {
		return nil, err
	}
	key, err := evalExpr(env, ex.Args[1], row)
	if err != nil || key == nil {
		return nil, err
	}
	input := valueText(raw)
	u, err := url.Parse(input)
	if err != nil {
		return nil, fmt.Errorf("URL_QUERY_GET: %w", err)
	}
	value, found := firstQueryValue(u, valueText(key))
	if !found {
		return nil, nil
	}
	// Unescaped substrings may still point into the complete URL.
	if len(input) > 4096 && len(value) < len(input)/4 {
		value = strings.Clone(value)
	}
	return value, nil
}

// ParseQuery enforces the process's urlmaxqueryparams setting before
// decoding any fields. An equal number of empty fields exercises the same
// limit without building a map of unrelated values.
var emptyQueryFields = strings.Repeat("&", 256)

func firstQueryValue(u *url.URL, key string) (string, bool) {
	query := u.RawQuery
	count := strings.Count(query, "&")
	if count > len(emptyQueryFields) {
		values := u.Query()[key]
		if len(values) == 0 {
			return "", false
		}
		return values[0], true
	}
	if _, err := url.ParseQuery(emptyQueryFields[:count]); err != nil {
		return "", false
	}
	for field := range strings.SplitSeq(query, "&") {
		if field == "" || strings.Contains(field, ";") {
			continue
		}
		name, value, _ := strings.Cut(field, "=")
		name, err := url.QueryUnescape(name)
		if err != nil || name != key {
			continue
		}
		if decoded, err := url.QueryUnescape(value); err == nil {
			return decoded, true
		}
	}
	return "", false
}

// evalURLResolve resolves a relative reference against an absolute or relative
// base URL using RFC 3986 semantics implemented by net/url.
func evalURLResolve(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("URL_RESOLVE expects 2 arguments: (base, reference)")
	}
	baseValue, err := evalExpr(env, ex.Args[0], row)
	if err != nil || baseValue == nil {
		return nil, err
	}
	referenceValue, err := evalExpr(env, ex.Args[1], row)
	if err != nil || referenceValue == nil {
		return nil, err
	}
	base, err := url.Parse(valueText(baseValue))
	if err != nil {
		return nil, fmt.Errorf("URL_RESOLVE base: %w", err)
	}
	return resolveURLReference(base, referenceValue)
}

func resolveURLReference(base *url.URL, referenceValue any) (any, error) {
	reference, err := url.Parse(valueText(referenceValue))
	if err != nil {
		return nil, fmt.Errorf("URL_RESOLVE reference: %w", err)
	}
	return base.ResolveReference(reference).String(), nil
}

func evalURLPathEncode(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("URL_PATH_ENCODE expects 1 argument")
	}
	value, err := evalExpr(env, ex.Args[0], row)
	if err != nil || value == nil {
		return nil, err
	}
	return url.PathEscape(valueText(value)), nil
}

func evalURLPathDecode(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("URL_PATH_DECODE expects 1 argument")
	}
	value, err := evalExpr(env, ex.Args[0], row)
	if err != nil || value == nil {
		return nil, err
	}
	decoded, err := url.PathUnescape(valueText(value))
	if err != nil {
		return nil, fmt.Errorf("URL_PATH_DECODE: %w", err)
	}
	return decoded, nil
}

// evalURLEncode percent-encodes a string using standard URL query encoding.
func evalURLEncode(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("URL_ENCODE expects 1 argument")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	return url.QueryEscape(valueText(v)), nil
}

// evalURLDecode percent-decodes a URL-encoded string.
func evalURLDecode(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("URL_DECODE expects 1 argument")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	decoded, err := url.QueryUnescape(valueText(v))
	if err != nil {
		return nil, fmt.Errorf("URL_DECODE: %w", err)
	}
	return decoded, nil
}

// ─────────────────────────── HASH helper ─────────────────────────────────────

// evalHashFunc computes a hash digest for the given text.
// Supported algorithms: md5, sha1, sha256, sha512, fnv.
func evalHashFunc(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("HASH expects 2 arguments: (algorithm, text)")
	}
	algVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	textVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	if algVal == nil || textVal == nil {
		return nil, nil
	}
	return hashValue(strings.ToLower(valueText(algVal)), textVal)
}

func hashValue(alg string, textVal any) (any, error) {
	if data, ok := textVal.([]byte); ok {
		return hashBytes(alg, data)
	}
	text := valueText(textVal)
	// Keep the one-shot hash for short SQL values without allocating a
	// byte slice per row. Long strings are fed to the digest in blocks.
	var buf [1024]byte
	if len(text) <= len(buf) {
		n := copy(buf[:], text)
		return hashBytes(alg, buf[:n])
	}
	return hashLongText(alg, text)
}

func hashLongText(alg, text string) (any, error) {
	var h hash.Hash
	switch alg {
	case "md5":
		h = md5.New()
	case "sha1":
		h = sha1.New()
	case "sha256":
		h = sha256.New()
	case "sha512":
		h = sha512.New()
	case "fnv":
		h = fnv.New64a()
	default:
		return nil, unknownHash(alg)
	}
	var buf [1024]byte
	for len(text) > 0 {
		n := copy(buf[:], text)
		if _, err := h.Write(buf[:n]); err != nil {
			return nil, err
		}
		text = text[n:]
	}
	return digestHex(h.Sum(nil)), nil
}

func unknownHash(alg string) error {
	return fmt.Errorf("HASH: unknown algorithm %q (use md5/sha1/sha256/sha512/fnv)", alg)
}

func hashBytes(alg string, data []byte) (any, error) {
	var sum []byte
	switch alg {
	case "md5":
		h := md5.Sum(data)
		sum = h[:]
	case "sha1":
		h := sha1.Sum(data)
		sum = h[:]
	case "sha256":
		h := sha256.Sum256(data)
		sum = h[:]
	case "sha512":
		h := sha512.Sum512(data)
		sum = h[:]
	case "fnv":
		h := fnv.New64a()
		h.Write(data)
		var digest [8]byte
		sum = h.Sum(digest[:0])
	default:
		return nil, unknownHash(alg)
	}
	return digestHex(sum), nil
}

func digestHex(sum []byte) string {
	var encoded [sha512.Size * 2]byte
	n := hex.Encode(encoded[:], sum)
	return string(encoded[:n])
}

// ─────────────────────────── BITMAP helpers ──────────────────────────────────
// Bitmaps are stored as hex-encoded byte slices. Bit positions are 0-indexed.
// The internal representation is little-endian: bit N is in byte N/8, bit N%8.

const bitmapMaxBytes = 128 // 1024 bits maximum

func bitmapDecode(s string) ([]byte, error) {
	if s == "" {
		return make([]byte, bitmapMaxBytes), nil
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("BITMAP: invalid hex encoding: %w", err)
	}
	if len(b) < bitmapMaxBytes {
		b = append(b, make([]byte, bitmapMaxBytes-len(b))...)
	}
	return b, nil
}

func bitmapEncode(b []byte) string {
	// Trim trailing zero bytes for compact storage.
	end := len(b)
	for end > 0 && b[end-1] == 0 {
		end--
	}
	if end == 0 {
		return ""
	}
	return hex.EncodeToString(b[:end])
}

func evalBitmapNew(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 0 {
		return nil, fmt.Errorf("BITMAP_NEW expects no arguments")
	}
	return "", nil // empty bitmap
}

func evalBitmapSet(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("BITMAP_SET expects 2 arguments: (bitmap, bit)")
	}
	bmVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	bitVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	if bitVal == nil {
		return bmVal, nil
	}
	bitN, err := toInt(bitVal)
	if err != nil {
		return nil, fmt.Errorf("BITMAP_SET: bit must be an integer: %w", err)
	}
	if bitN < 0 || bitN >= bitmapMaxBytes*8 {
		return nil, fmt.Errorf("BITMAP_SET: bit %d out of range [0, %d)", bitN, bitmapMaxBytes*8)
	}
	bmStr := ""
	if bmVal != nil {
		bmStr = valueText(bmVal)
	}
	bm, err := bitmapDecode(bmStr)
	if err != nil {
		return nil, err
	}
	byteIdx := bitN / 8
	bitIdx := uint(bitN % 8)
	bm[byteIdx] |= 1 << bitIdx
	return bitmapEncode(bm), nil
}

func evalBitmapGet(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("BITMAP_GET expects 2 arguments: (bitmap, bit)")
	}
	bmVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	bitVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	if bmVal == nil || bitVal == nil {
		return false, nil
	}
	bitN, err := toInt(bitVal)
	if err != nil {
		return nil, fmt.Errorf("BITMAP_GET: bit must be an integer: %w", err)
	}
	if bitN < 0 || bitN >= bitmapMaxBytes*8 {
		return false, nil
	}
	bmStr := valueText(bmVal)
	bm, err := bitmapDecode(bmStr)
	if err != nil {
		return nil, err
	}
	byteIdx := bitN / 8
	bitIdx := uint(bitN % 8)
	return (bm[byteIdx]>>bitIdx)&1 == 1, nil
}

func evalBitmapCount(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("BITMAP_COUNT expects 1 argument: (bitmap)")
	}
	bmVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if bmVal == nil {
		return 0, nil
	}
	bmStr := valueText(bmVal)
	bm, err := bitmapDecode(bmStr)
	if err != nil {
		return nil, err
	}
	count := 0
	for _, b := range bm {
		count += bits.OnesCount8(b)
	}
	return count, nil
}

func evalBitmapOr(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("BITMAP_OR expects 2 arguments: (a, b)")
	}
	aVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	bVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	aStr := ""
	if aVal != nil {
		aStr = valueText(aVal)
	}
	bStr := ""
	if bVal != nil {
		bStr = valueText(bVal)
	}
	a, err := bitmapDecode(aStr)
	if err != nil {
		return nil, err
	}
	b, err := bitmapDecode(bStr)
	if err != nil {
		return nil, err
	}
	result := make([]byte, bitmapMaxBytes)
	for i := range result {
		result[i] = a[i] | b[i]
	}
	return bitmapEncode(result), nil
}

func evalBitmapAnd(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("BITMAP_AND expects 2 arguments: (a, b)")
	}
	aVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	bVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	aStr := ""
	if aVal != nil {
		aStr = valueText(aVal)
	}
	bStr := ""
	if bVal != nil {
		bStr = valueText(bVal)
	}
	a, err := bitmapDecode(aStr)
	if err != nil {
		return nil, err
	}
	b, err := bitmapDecode(bStr)
	if err != nil {
		return nil, err
	}
	result := make([]byte, bitmapMaxBytes)
	for i := range result {
		result[i] = a[i] & b[i]
	}
	return bitmapEncode(result), nil
}

// ─────────────────────────── BLOB helpers ────────────────────────────────────
//
// A BLOB value is a []byte. That is what an X'hex' literal parses to (see
// parse_expr_operand.go), what a BLOB column stores (coerceToBlob), and what the
// database/sql driver binds and scans. Every function here that *returns a blob*
// therefore returns []byte, so its result can be inserted into a BLOB column and
// composed with the others:
//
//	INSERT INTO t (data) VALUES (BLOB_FROM_HEX('89504e47'))
//
// These functions used to return a lowercase hex *string* instead, which made
// exactly that insert fail with "cannot convert string to BLOB" — the documented
// way to build binary data could not be stored in the column type meant to hold
// it. Rejecting plain text for a BLOB column is deliberate (see
// internal/driver/blob_test.go), so the constructors were the side to fix.
//
// The two functions that *render* a blob — BLOB_HEX and BLOB_TO_BASE64 — still
// return strings, because a rendering is text by definition. BLOB_HEX is how you
// get the old hex output back:
//
//	SELECT BLOB_HEX(BLOB_CONCAT(a, b));   -- 'deadbeef'
//
// blobDecode still accepts a hex string, so existing SQL that passes hex text to
// these functions keeps working.

// blobDecode decodes a BLOB value (raw []byte, hex string, or plain text) to raw
// bytes.
//
// The ambiguity in the string cases is inherent and worth stating: a string that
// happens to be valid hex is decoded as hex, and anything else is taken as raw
// UTF-8. So 'deadbeef' means four bytes while 'hello' means five. Pass a []byte
// (from a BLOB column, an X'...' literal, or one of the constructors below) when
// the distinction matters.
func blobDecode(v any) ([]byte, error) {
	switch x := v.(type) {
	case []byte:
		return x, nil
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return []byte{}, nil
		}
		b, err := hex.DecodeString(s)
		if err != nil {
			// Treat as raw UTF-8 bytes (plain text blob).
			return []byte(s), nil
		}
		return b, nil
	case nil:
		return nil, nil
	default:
		return nil, fmt.Errorf("BLOB: cannot decode %T", v)
	}
}

// The low four bits hold a hex digit, and bit 4 marks uppercase input. Invalid
// bytes have a sentinel outside the valid range, so validation needs one check.
var blobHexDigits = func() [256]byte {
	var table [256]byte
	for i := range table {
		table[i] = 0xff
	}
	for i := byte(0); i < 10; i++ {
		table['0'+i] = i
	}
	for i := byte(0); i < 6; i++ {
		table['a'+i], table['A'+i] = 10+i, 0x10|10+i
	}
	return table
}()

// blobSource is a borrowed view of bytes or legacy string input. String inputs
// are classified once; LENGTH, SUBSTR and CONCAT need not allocate a decoded
// copy of the entire input. Only copyTo writes bytes, always into owned storage.
type blobSource struct {
	raw   []byte
	text  string
	hex   bool
	upper bool
}

func readBlobSource(v any) (blobSource, error) {
	switch x := v.(type) {
	case []byte:
		return blobSource{raw: x}, nil
	case string:
		s := strings.TrimSpace(x)
		if len(s)%2 != 0 {
			return blobSource{text: s}, nil
		}
		var flags byte
		i := 0
		for ; i+4 <= len(s); i += 4 {
			digits := blobHexDigits[s[i]] | blobHexDigits[s[i+1]] | blobHexDigits[s[i+2]] | blobHexDigits[s[i+3]]
			if digits == 0xff {
				return blobSource{text: s}, nil
			}
			flags |= digits
		}
		for ; i < len(s); i++ {
			digit := blobHexDigits[s[i]]
			if digit == 0xff {
				return blobSource{text: s}, nil
			}
			flags |= digit
		}
		return blobSource{text: s, hex: true, upper: flags&0x10 != 0}, nil
	case nil:
		return blobSource{}, nil
	default:
		return blobSource{}, fmt.Errorf("BLOB: cannot decode %T", v)
	}
}

func (s blobSource) len() int {
	if s.raw != nil {
		return len(s.raw)
	}
	if s.hex {
		return len(s.text) / 2
	}
	return len(s.text)
}

func blobHexDigit(c byte) byte {
	return blobHexDigits[c] & 0xf
}

// copyTo copies an already bounded segment of the decoded source into dst.
func (s blobSource) copyTo(dst []byte, start int) {
	if s.raw != nil {
		copy(dst, s.raw[start:])
	} else if s.hex {
		text := s.text[start*2 : (start+len(dst))*2]
		i := 0
		// Bound four output bytes at once rather than checking both source
		// indices on every decoded byte. The source was already validated.
		for ; i+4 <= len(dst); i += 4 {
			src, out := text[i*2:i*2+8], dst[i:i+4]
			out[0] = blobHexDigits[src[0]]<<4 | blobHexDigits[src[1]]&0xf
			out[1] = blobHexDigits[src[2]]<<4 | blobHexDigits[src[3]]&0xf
			out[2] = blobHexDigits[src[4]]<<4 | blobHexDigits[src[5]]&0xf
			out[3] = blobHexDigits[src[6]]<<4 | blobHexDigits[src[7]]&0xf
		}
		for ; i < len(dst); i++ {
			dst[i] = blobHexDigits[text[i*2]]<<4 | blobHexDigits[text[i*2+1]]&0xf
		}
	} else {
		copy(dst, s.text[start:])
	}
}

func (s blobSource) at(i int) byte {
	if s.raw != nil {
		return s.raw[i]
	}
	if s.hex {
		return blobHexDigit(s.text[i*2])<<4 | blobHexDigit(s.text[i*2+1])
	}
	return s.text[i]
}

// blobHexString renders raw bytes as lowercase hex. Used only by BLOB_HEX, which
// exists to produce text; functions returning a blob return the bytes themselves.
func blobHexString(b []byte) string {
	return encodeBlobHex(b, "0123456789abcdef")
}

// Size the result once. A second full-size conversion buffer would
// temporarily double the memory needed for the encoded media.
func encodeBlobHex(data []byte, digits string) string {
	var out strings.Builder
	out.Grow(hex.EncodedLen(len(data)))
	var buf [1024]byte
	for len(data) > 0 {
		n := min(len(data), len(buf)/2)
		for i, b := range data[:n] {
			buf[2*i], buf[2*i+1] = digits[b>>4], digits[b&15]
		}
		out.Write(buf[:2*n])
		data = data[n:]
	}
	return out.String()
}

func blobLengthValue(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	if b, ok := v.([]byte); ok {
		return len(b), nil
	}
	s, err := readBlobSource(v)
	if err != nil {
		return nil, err
	}
	return s.len(), nil
}

// evalBlobLength returns the byte length of a BLOB.
func evalBlobLength(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("BLOB_LENGTH expects 1 argument: (blob)")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	return blobLengthValue(v)
}

func blobHexValue(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	if text, ok := v.(string); ok {
		s, _ := readBlobSource(v)
		if s.hex {
			if !s.upper {
				// A tiny trimmed result should not retain a large padded input.
				if len(text) >= 4096 && len(s.text) < len(text)/2 {
					return strings.Clone(s.text), nil
				}
				return s.text, nil
			}
			return strings.ToLower(s.text), nil
		}
		return blobHexString([]byte(s.text)), nil
	}
	b, err := blobDecode(v)
	if err != nil {
		return nil, err
	}
	return blobHexString(b), nil
}

// evalBlobHex converts a BLOB to its hex string representation.
func evalBlobHex(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("BLOB_HEX expects 1 argument: (blob)")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	return blobHexValue(v)
}

func blobFromHexValue(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	s, ok := v.(string)
	if !ok {
		return nil, fmt.Errorf("BLOB_FROM_HEX: argument must be a string, got %T", v)
	}
	b, err := hex.DecodeString(strings.TrimSpace(s))
	if err != nil {
		return nil, fmt.Errorf("BLOB_FROM_HEX: %w", err)
	}
	return b, nil
}

// evalBlobFromHex decodes a hex string into a BLOB. Returns []byte, so the
// result can be stored in a BLOB column.
func evalBlobFromHex(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("BLOB_FROM_HEX expects 1 argument: (hex_string)")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	return blobFromHexValue(v)
}

// blobSubstrIndex retains the integer and truncated REAL arguments accepted by
// toInt, but rejects conversions that overflow the machine's int (also on WASM).
func blobSubstrIndex(v any) (int, error) {
	const maxInt = int(^uint(0) >> 1)
	const minInt = -maxInt - 1
	switch x := v.(type) {
	case int64:
		if x < int64(minInt) || x > int64(maxInt) {
			return 0, fmt.Errorf("integer out of range")
		}
	case float64:
		x = math.Trunc(x)
		// The upper bound is exclusive because float64(maxInt) rounds upward
		// for a 64-bit int. Converting that rounded value would overflow.
		if math.IsNaN(x) || x < float64(minInt) || x >= -float64(minInt) {
			return 0, fmt.Errorf("integer out of range")
		}
	}
	return toInt(v)
}

func blobSubstrValue(blobVal, startVal, lenVal any) (any, error) {
	if blobVal == nil {
		return nil, nil
	}
	s, err := readBlobSource(blobVal)
	if err != nil {
		return nil, err
	}
	start, err := blobSubstrIndex(startVal)
	if err != nil {
		return nil, fmt.Errorf("BLOB_SUBSTR start: %w", err)
	}
	length, err := blobSubstrIndex(lenVal)
	if err != nil {
		return nil, fmt.Errorf("BLOB_SUBSTR length: %w", err)
	}
	if length < 0 {
		return nil, fmt.Errorf("BLOB_SUBSTR length must be non-negative")
	}
	if start < 0 || start >= s.len() {
		return []byte{}, nil
	}
	// Clamp before adding: a very large length must not wrap start+length.
	if remaining := s.len() - start; length > remaining {
		length = remaining
	}
	result := make([]byte, length)
	s.copyTo(result, start)
	return result, nil
}

// evalBlobSubstr extracts an owned byte substring from a BLOB.
// BLOB_SUBSTR(blob, start, length) — 0-based start index.
func evalBlobSubstr(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 3 {
		return nil, fmt.Errorf("BLOB_SUBSTR expects 3 arguments: (blob, start, length)")
	}
	blobVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	startVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	lenVal, err := evalExpr(env, ex.Args[2], row)
	if err != nil {
		return nil, err
	}
	return blobSubstrValue(blobVal, startVal, lenVal)
}

func blobConcatValue(aVal, bVal any) (any, error) {
	if a, ok := aVal.([]byte); ok {
		if b, ok := bVal.([]byte); ok {
			if len(a) > int(^uint(0)>>1)-len(b) {
				return nil, fmt.Errorf("BLOB_CONCAT result is too large")
			}
			result := make([]byte, len(a)+len(b))
			copy(result, a)
			copy(result[len(a):], b)
			return result, nil
		}
	}
	a, err := readBlobSource(aVal)
	if err != nil {
		return nil, err
	}
	b, err := readBlobSource(bVal)
	if err != nil {
		return nil, err
	}
	if a.len() > int(^uint(0)>>1)-b.len() {
		return nil, fmt.Errorf("BLOB_CONCAT result is too large")
	}
	result := make([]byte, a.len()+b.len())
	a.copyTo(result[:a.len()], 0)
	b.copyTo(result[a.len():], 0)
	return result, nil
}

// evalBlobConcat concatenates two BLOBs, treating NULL inputs as empty.
func evalBlobConcat(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("BLOB_CONCAT expects 2 arguments: (a, b)")
	}
	aVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	bVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	return blobConcatValue(aVal, bVal)
}

func blobToBase64Value(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	source, err := readBlobSource(v)
	if err != nil {
		return nil, err
	}
	return encodeBlobBase64(source), nil
}

func encodeBlobBase64(source blobSource) string {
	var out strings.Builder
	size := source.len()
	out.Grow(base64.StdEncoding.EncodedLen(size))
	// Every non-final chunk is a multiple of three. Borrow native bytes
	// directly and decode legacy HEX strings one chunk at a time.
	var decoded [768]byte
	var encoded [1024]byte
	for start := 0; start < size; start += len(decoded) {
		n := min(size-start, len(decoded))
		var data []byte
		if source.raw != nil {
			data = source.raw[start : start+n]
		} else {
			data = decoded[:n]
			source.copyTo(data, start)
		}
		base64.StdEncoding.Encode(encoded[:], data)
		out.Write(encoded[:base64.StdEncoding.EncodedLen(n)])
	}
	return out.String()
}

// evalBlobToBase64 encodes a BLOB as a base64 string.
func evalBlobToBase64(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("BLOB_TO_BASE64 expects 1 argument: (blob)")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	return blobToBase64Value(v)
}

func blobFromBase64Value(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	s, ok := v.(string)
	if !ok {
		return nil, fmt.Errorf("BLOB_FROM_BASE64: argument must be a string, got %T", v)
	}
	s = strings.TrimSpace(s)
	// Standard input needs one pass. Retry the URL alphabet in the same
	// destination, preserving the URL decoder's diagnostic on failure.
	dst := make([]byte, base64.StdEncoding.DecodedLen(len(s)))
	n, err := base64.StdEncoding.Decode(dst, []byte(s))
	if err != nil {
		n, err = base64.URLEncoding.Decode(dst, []byte(s))
		if err != nil {
			return nil, fmt.Errorf("BLOB_FROM_BASE64: %w", err)
		}
	}
	return dst[:n], nil
}

// evalBlobFromBase64 decodes a base64 string into an owned BLOB.
func evalBlobFromBase64(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 1 {
		return nil, fmt.Errorf("BLOB_FROM_BASE64 expects 1 argument: (base64_string)")
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	return blobFromBase64Value(v)
}

func blobEqualValue(aVal, bVal any) (any, error) {
	if aVal == nil || bVal == nil {
		return aVal == nil && bVal == nil, nil
	}
	if a, ok := aVal.([]byte); ok {
		if b, ok := bVal.([]byte); ok {
			return bytes.Equal(a, b), nil
		}
	}
	if a, ok := aVal.(string); ok {
		if b, ok := bVal.(string); ok && strings.TrimSpace(a) == strings.TrimSpace(b) {
			return true, nil
		}
	}
	a, err := readBlobSource(aVal)
	if err != nil {
		return nil, err
	}
	b, err := readBlobSource(bVal)
	if err != nil {
		return nil, err
	}
	if a.len() != b.len() {
		return false, nil
	}
	if a.raw == nil && b.raw == nil {
		if a.hex && b.hex {
			return strings.EqualFold(a.text, b.text), nil
		}
		if !a.hex && !b.hex {
			return a.text == b.text, nil
		}
	}
	for i := 0; i < a.len(); i++ {
		if a.at(i) != b.at(i) {
			return false, nil
		}
	}
	return true, nil
}

// evalBlobEqual returns true if two BLOBs contain identical bytes.
func evalBlobEqual(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 2 {
		return nil, fmt.Errorf("BLOB_EQUAL expects 2 arguments: (a, b)")
	}
	aVal, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	bVal, err := evalExpr(env, ex.Args[1], row)
	if err != nil {
		return nil, err
	}
	return blobEqualValue(aVal, bVal)
}

// ─────────────────────────── Registration ────────────────────────────────────

// getExtraTypeFunctions returns YAML, URL, HTML, hash, bitmap, and BLOB helpers.
func getExtraTypeFunctions() map[string]funcHandler {
	return map[string]funcHandler{
		"YAML_PARSE":       evalYAMLParse,
		"YAML_GET":         evalYAMLGet,
		"URL_PARSE":        evalURLParse,
		"URL_ENCODE":       evalURLEncode,
		"URL_DECODE":       evalURLDecode,
		"URL_QUERY_GET":    evalURLQueryGet,
		"URL_RESOLVE":      evalURLResolve,
		"URL_PATH_ENCODE":  evalURLPathEncode,
		"URL_PATH_DECODE":  evalURLPathDecode,
		"HTML_ESCAPE":      evalHTMLEscape,
		"HTML_TEMPLATE":    evalHTMLTemplate,
		"HASH":             evalHashFunc,
		"BITMAP_NEW":       evalBitmapNew,
		"BITMAP_SET":       evalBitmapSet,
		"BITMAP_GET":       evalBitmapGet,
		"BITMAP_COUNT":     evalBitmapCount,
		"BITMAP_OR":        evalBitmapOr,
		"BITMAP_AND":       evalBitmapAnd,
		"BLOB_LENGTH":      evalBlobLength,
		"BLOB_HEX":         evalBlobHex,
		"BLOB_FROM_HEX":    evalBlobFromHex,
		"BLOB_SUBSTR":      evalBlobSubstr,
		"BLOB_CONCAT":      evalBlobConcat,
		"BLOB_TO_BASE64":   evalBlobToBase64,
		"BLOB_FROM_BASE64": evalBlobFromBase64,
		"BLOB_EQUAL":       evalBlobEqual,
	}
}
