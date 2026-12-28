//go:build tinysql_minimal

package structured

import (
	"errors"
	"io"
)

var errUnavailable = errors.New("YAML and TOML are unavailable in tinysql_minimal builds")

const Available = false

func YAMLReader(io.Reader) func() (any, error) {
	return func() (any, error) { return nil, errUnavailable }
}
func TOML(io.Reader) (map[string]any, error)           { return nil, errUnavailable }
func WriteYAML(io.Writer, []map[string]any, int) error { return errUnavailable }
func WriteTOML(io.Writer, []map[string]any, int) error { return errUnavailable }
