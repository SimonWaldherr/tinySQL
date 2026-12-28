package importer

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Record paths are case-sensitive. A numeric component indexes an array
// only when the parent is itself an array.
func recordPath(path string) ([]string, error) {
	if path == "" {
		return nil, nil
	}
	parts := strings.Split(path, ".")
	for _, key := range parts {
		if key == "" {
			return nil, fmt.Errorf("empty component in record path %q", path)
		}
	}
	return parts, nil
}

func selectRecords(v any, parts []string) (any, error) {
	for _, key := range parts {
		switch parent := v.(type) {
		case map[string]any:
			v = parent[key]
		case []any:
			index, err := strconv.Atoi(key)
			if err != nil || index < 0 || index >= len(parent) {
				return nil, fmt.Errorf("invalid array index %q", key)
			}
			v = parent[index]
		default:
			return nil, fmt.Errorf("cannot descend into %q", key)
		}
		if v == nil {
			return nil, fmt.Errorf("missing or null record path component %q", key)
		}
	}
	return v, nil
}

// skipJSONValue traverses an unrelated sibling without decoding it into a
// map or retaining an array-sized RawMessage in the decoder.
func skipJSONValue(dec *json.Decoder) error {
	depth := 0
	for {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		switch tok {
		case json.Delim('{'), json.Delim('['):
			depth++
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
		if depth <= 0 {
			return nil
		}
	}
}

// seekJSONRecords stops before the first matching record. Track enclosing
// objects so that errors after the selected array are still reported.
func seekJSONRecords(dec *json.Decoder, parts []string) (documentReader, error) {
	parents := make([]json.Delim, 0, len(parts))
	for _, key := range parts {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		delim, _ := tok.(json.Delim)
		parents = append(parents, delim)
		switch delim {
		case '{':
			found := false
			for dec.More() {
				k, err := dec.Token()
				if err != nil {
					return nil, err
				}
				if k == key {
					found = true
					break
				}
				if err := skipJSONValue(dec); err != nil {
					return nil, err
				}
			}
			if !found {
				return nil, fmt.Errorf("missing JSON record path component %q", key)
			}
		case '[':
			n, err := strconv.Atoi(key)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("invalid JSON array index %q", key)
			}
			for i := 0; i < n; i++ {
				if !dec.More() {
					return nil, fmt.Errorf("JSON array index %d out of range", n)
				}
				if err := skipJSONValue(dec); err != nil {
					return nil, err
				}
			}
			if !dec.More() {
				return nil, fmt.Errorf("JSON array index %d out of range", n)
			}
		default:
			return nil, fmt.Errorf("cannot descend into JSON component %q", key)
		}
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if tok != json.Delim('[') && tok != json.Delim('{') {
		return nil, errors.New("expected a JSON object or array of objects")
	}
	single := tok == json.Delim('{')
	done := false
	return func(dst map[string]any) (map[string]any, error) {
		if done {
			return nil, io.EOF
		}
		if !single && dec.More() {
			clear(dst)
			if err := dec.Decode(&dst); err != nil {
				return nil, fmt.Errorf("decode JSON record: %w", err)
			}
			if dst == nil && len(parts) != 0 {
				return nil, errors.New("expected an object in JSON record array")
			}
			return dst, nil
		}
		done = true
		if single {
			clear(dst)
			if dst == nil {
				dst = make(map[string]any)
			}
			for dec.More() {
				k, err := dec.Token()
				if err != nil {
					return nil, fmt.Errorf("read JSON record: %w", err)
				}
				var v any
				if err := dec.Decode(&v); err != nil {
					return nil, fmt.Errorf("read JSON record: %w", err)
				}
				dst[k.(string)] = v
			}
		}
		if _, err := dec.Token(); err != nil {
			return nil, fmt.Errorf("close JSON records: %w", err)
		}
		if err := finishJSONRecords(dec, parents, parts); err != nil {
			return nil, fmt.Errorf("after JSON records: %w", err)
		}
		if single {
			return dst, nil
		}
		return nil, io.EOF
	}, nil
}

func finishJSONRecords(dec *json.Decoder, parents []json.Delim, parts []string) error {
	for i := len(parents) - 1; i >= 0; i-- {
		for dec.More() {
			if parents[i] == '{' {
				k, err := dec.Token()
				if err != nil {
					return err
				}
				if k == parts[i] {
					return fmt.Errorf("duplicate JSON record path component %q", k)
				}
			}
			if err := skipJSONValue(dec); err != nil {
				return err
			}
		}
		if _, err := dec.Token(); err != nil {
			return fmt.Errorf("close JSON parent: %w", err)
		}
	}
	if _, err := dec.Token(); err != io.EOF {
		if err != nil {
			return fmt.Errorf("after JSON document: %w", err)
		}
		return errors.New("trailing data after JSON document")
	}
	return nil
}
