// JSON path evaluation for JSON_GET and JSON_SET.
package engine

import (
	"encoding/json"
	"maps"
	"strconv"
	"strings"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
)

// Cache only path syntax, never document values. Both entry count and retained
// path length are bounded; callers treat compiled segments as immutable.
const jsonPathCacheEntries = 256
const jsonPathCacheMaxBytes = 4096

var jsonPathCache = struct {
	sync.RWMutex
	paths map[string][]pathPart
}{paths: make(map[string][]pathPart)}

func cachedJSONPath(path string) []pathPart {
	if len(path) > jsonPathCacheMaxBytes {
		return parseJSONPath(path)
	}
	jsonPathCache.RLock()
	parts, ok := jsonPathCache.paths[path]
	jsonPathCache.RUnlock()
	if ok {
		return parts
	}
	// A substring may otherwise retain a much larger input document.
	path = strings.Clone(path)
	parts = parseJSONPath(path)
	jsonPathCache.Lock()
	defer jsonPathCache.Unlock()
	if existing, ok := jsonPathCache.paths[path]; ok {
		return existing
	}
	if len(jsonPathCache.paths) >= jsonPathCacheEntries {
		clear(jsonPathCache.paths)
	}
	jsonPathCache.paths[path] = parts
	return parts
}

type pathPart struct {
	key string
	idx int
}

// parseJSONPath splits a "a.b[2].c"-style path into its segments. Segment
// text is sliced directly out of s (start:i) instead of the previous
// `cur += string(s[i])` accumulator, which reallocated and copied the whole
// segment-so-far on every character -- quadratic in segment length, and pure
// waste next to a slice expression that costs nothing.
func parseJSONPath(s string) []pathPart {
	var out []pathPart
	start := 0
	i := 0
	for i < len(s) {
		switch s[i] {
		case '.':
			if i > start {
				out = append(out, pathPart{key: s[start:i], idx: -1})
			}
			i++
			start = i
		case '[':
			if i > start {
				out = append(out, pathPart{key: s[start:i], idx: -1})
			}
			j := i + 1
			for j < len(s) && s[j] != ']' {
				j++
			}
			if j <= len(s)-1 {
				n, _ := strconv.Atoi(s[i+1 : j])
				out = append(out, pathPart{idx: n})
				i = j + 1
			} else {
				// No closing ']': the original accumulator flushed cur (empty
				// here) and left the stray '[' out of every key, resuming
				// from the next character -- so drop it here too.
				i++
			}
			start = i
		default:
			i++
		}
	}
	if i > start {
		out = append(out, pathPart{key: s[start:], idx: -1})
	}
	return out
}

// arrayIndex resolves a path part to a slice index for a []any container.
// Bracket syntax ("items[0]") already sets p.idx >= 0 explicitly. A bare dot
// segment ("items.0") always parses to {key: "0", idx: -1} -- parseJSONPath
// has no way to know ahead of time whether "0" will land on a map or an
// array -- so once the segment lands on a []any (which has no other way to
// be addressed than by position), it is resolved here by parsing p.key as a
// decimal index. ok is false when neither source yields a valid index.
func arrayIndex(p pathPart) (int, bool) {
	if p.idx >= 0 {
		return p.idx, true
	}
	// Most object keys are not indices. Avoid constructing a parse error
	// when JSON_SET is deciding which container to create.
	if p.key == "" || ((p.key[0] < '0' || p.key[0] > '9') && p.key[0] != '+' && p.key[0] != '-') {
		return 0, false
	}
	n, err := strconv.Atoi(p.key)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func jsonGet(v any, path string) any {
	if v == nil || path == "" {
		return nil
	}
	return jsonGetByParts(v, cachedJSONPath(path))
}

func jsonGetByParts(v any, parts []pathPart) any {
	// Imports store composite cells as JSON text. Validate the entire input
	// while materializing only the selected branch of compact documents.
	var text string
	switch raw := v.(type) {
	case string:
		text = raw
	case []byte:
		text = string(raw)
	case json.RawMessage:
		text = string(raw)
	}
	if text != "" && len(parts) > 0 {
		s := fastJSON{b: text}
		s.skipSpace()
		if s.i == len(text) || (text[s.i] != '{' && text[s.i] != '[') {
			return nil
		}
		value, ok := s.readField(parts, 0)
		s.skipSpace()
		if ok && s.i == len(text) {
			return value
		}
		var decoded any
		if json.Unmarshal([]byte(text), &decoded) != nil {
			return nil
		}
		v = decoded
	}
	value, _ := lookupDocumentPath(v, parts)
	return value
}

// lookupDocumentPath distinguishes an explicit null at the final segment
// from an absent key, an out-of-range index or a scalar intermediate.
func lookupDocumentPath(cur any, parts []pathPart) (any, bool) {
	for _, p := range parts {
		switch c := cur.(type) {
		case bson.Value:
			key := p.key
			if c.Type == 4 {
				idx, ok := arrayIndex(p)
				if !ok {
					return nil, false
				}
				key = strconv.Itoa(idx)
			}
			value, ok := bson.LookupField(c, key)
			if !ok {
				return nil, false
			}
			cur = value
		case map[string]any:
			value, ok := c[p.key]
			if !ok {
				return nil, false
			}
			cur = value
		case []any:
			idx, ok := arrayIndex(p)
			if !ok || idx >= len(c) {
				return nil, false
			}
			cur = c[idx]
		default:
			return nil, false
		}
	}
	return cur, true
}

// jsonSet updates an owned document in place. SQL uses copyPath so a
// result never writes into an input row or an earlier snapshot.
func jsonSet(v any, path string, value any) any {
	return setJSONParts(v, cachedJSONPath(path), value, false)
}

// Return each updated child to its parent, including a replacement slice
// when the last array index extends the array. Only the path is copied.
func setJSONParts(v any, parts []pathPart, value any, copyPath bool) any {
	if doc, ok := v.(bson.Value); ok {
		v, _ = doc.Container()
	}
	if len(parts) == 0 {
		return value
	}
	p := parts[0]
	if v == nil {
		if p.idx >= 0 {
			v = make([]any, p.idx+1)
		} else {
			v = make(map[string]any)
		}
		copyPath = false
	}
	switch c := v.(type) {
	case map[string]any:
		if p.idx >= 0 {
			return v
		}
		if copyPath {
			c = maps.Clone(c)
		}
		if c == nil {
			c = make(map[string]any)
		}
		c[p.key] = jsonChildValue(c[p.key], parts[1:], value, copyPath)
		return c
	case []any:
		idx, ok := arrayIndex(p)
		if !ok || (idx >= len(c) && len(parts) > 1) {
			return v
		}
		if copyPath || idx >= len(c) {
			out := make([]any, max(len(c), idx+1))
			copy(out, c)
			c = out
		}
		c[idx] = jsonChildValue(c[idx], parts[1:], value, copyPath)
		return c
	default:
		return v
	}
}

// A dotted numeric segment creates a nested array, while a numeric
// root key is an object key unless explicitly bracketed.
func jsonChildValue(child any, parts []pathPart, value any, copyPath bool) any {
	if len(parts) == 0 {
		return value
	}
	if child == nil {
		if idx, ok := arrayIndex(parts[0]); ok {
			child = make([]any, idx+1)
		}
		copyPath = false
	}
	return setJSONParts(child, parts, value, copyPath)
}
