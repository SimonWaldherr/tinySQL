package importer

import (
	"context"
	"fmt"
	"io"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
	"github.com/SimonWaldherr/tinySQL/internal/structured"
)

// ImportYAML accepts a stream of mappings or sequences of mappings.
func ImportYAML(ctx context.Context, db *storage.DB, tenant, tableName string, src io.Reader, opts *ImportOptions) (*ImportResult, error) {
	return importStructured(ctx, db, tenant, tableName, src, opts, "YAML")
}

// ImportTOML reads a root table or a single top-level array of tables.
func ImportTOML(ctx context.Context, db *storage.DB, tenant, tableName string, src io.Reader, opts *ImportOptions) (*ImportResult, error) {
	return importStructured(ctx, db, tenant, tableName, src, opts, "TOML")
}

func importStructured(ctx context.Context, db *storage.DB, tenant, tableName string, src io.Reader, opts *ImportOptions, format string) (*ImportResult, error) {
	if opts == nil {
		opts = &ImportOptions{}
	}
	applyDefaults(opts)
	parts, err := recordPath(opts.RecordPath)
	if err != nil {
		return nil, err
	}
	src = limitInput(ctx, src, opts)
	var read func() (any, error)
	if format == "YAML" {
		read = structured.YAMLReader(src)
	} else {
		doc, err := structured.TOML(src)
		if err != nil {
			return nil, fmt.Errorf("read TOML: %w", err)
		}
		var root any = doc
		if len(parts) == 0 {
			root = tomlRecords(doc)
		}
		read = func() (any, error) {
			if root == nil {
				return nil, io.EOF
			}
			v := root
			root = nil
			return v, nil
		}
	}
	var pending []any
	next := func(_ map[string]any) (map[string]any, error) {
		for len(pending) == 0 {
			v, err := read()
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			v, err = selectRecords(v, parts)
			if err != nil {
				return nil, fmt.Errorf("%s record path %q: %w", format, opts.RecordPath, err)
			}
			switch x := v.(type) {
			case map[string]any:
				return x, nil
			case []any:
				pending = x
			default:
				return nil, fmt.Errorf("%s: expected a mapping or sequence of mappings", format)
			}
		}
		row, ok := pending[0].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s: expected a mapping in record sequence", format)
		}
		pending[0] = nil
		pending = pending[1:]
		return row, nil
	}
	return importDocuments(ctx, db, tenant, tableName, opts, &ImportResult{Encoding: "utf-8"}, next, format)
}

// Flatten an array of tables only when there are no sibling fields to lose.
func tomlRecords(doc map[string]any) any {
	if len(doc) != 1 {
		return doc
	}
	for _, value := range doc {
		rows, ok := value.([]any)
		if !ok || len(rows) == 0 {
			return doc
		}
		for _, item := range rows {
			if _, ok := item.(map[string]any); !ok {
				return doc
			}
		}
		return rows
	}
	return doc
}
