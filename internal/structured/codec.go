//go:build !tinysql_minimal

// Package structured isolates the optional document codecs from minimal builds.
package structured

import (
	"fmt"
	"io"

	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"
)

const Available = true

func YAMLReader(r io.Reader) func() (any, error) {
	d := yaml.NewDecoder(r)
	return func() (any, error) {
		var v any
		if err := d.Decode(&v); err != nil {
			return nil, err
		}
		if err := validateTree(v, false); err != nil {
			return nil, err
		}
		return v, nil
	}
}

func TOML(r io.Reader) (map[string]any, error) {
	var v map[string]any
	err := toml.NewDecoder(r).Decode(&v)
	return v, err
}

func WriteYAML(w io.Writer, rows []map[string]any, _ int) error {
	enc := yaml.NewEncoder(w)
	enc.SetIndent(2)
	if err := enc.Encode(rows); err != nil {
		return err
	}
	return enc.Close()
}

func WriteTOML(w io.Writer, rows []map[string]any, offset int) error {
	for i, row := range rows {
		for k, v := range row {
			if err := validateTree(v, true); err != nil {
				return fmt.Errorf("TOML row %d, column %q: %w", offset+i+1, k, err)
			}
		}
	}
	// Keep the same blank line between tables across batch boundaries.
	if offset > 0 {
		if _, err := io.WriteString(w, "\n"); err != nil {
			return err
		}
	}
	return toml.NewEncoder(w).Encode(map[string]any{"rows": rows})
}

// Non-string YAML keys can collide when converted to JSON object keys.
// TOML encoders may silently omit nil-valued fields, even in nested tables.
func validateTree(v any, rejectNull bool) error {
	switch x := v.(type) {
	case nil:
		if rejectNull {
			return fmt.Errorf("cannot represent NULL")
		}
	case map[any]any:
		return fmt.Errorf("mapping keys must be strings")
	case map[string]any:
		for _, child := range x {
			if err := validateTree(child, rejectNull); err != nil {
				return err
			}
		}
	case []any:
		for _, child := range x {
			if err := validateTree(child, rejectNull); err != nil {
				return err
			}
		}
	}
	return nil
}
