package engine

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// HYBRID_SEARCH is the search-box-oriented form of RAG_SEARCH:
//
//	HYBRID_SEARCH(table, vector_column, text_column, search_term,
//	              query_vector, k [, options_json])
//
// search_term and query_vector represent the same user input: callers create
// query_vector with the embedding model that was used for vector_column.
// HYBRID_SEARCH uses the string for BM25/wildcard retrieval and the vector for
// semantic retrieval, then reciprocal-rank-fuses both candidate lists.
type HybridSearchTableFunc struct {
	name string
}

func (f *HybridSearchTableFunc) Name() string {
	if f.name == "" {
		return "HYBRID_SEARCH"
	}
	return f.name
}

func (f *HybridSearchTableFunc) ValidateArgs(args []Expr) error {
	if len(args) < 6 || len(args) > 7 {
		return fmt.Errorf("%s requires 6-7 arguments: (table, vector_column, text_column, search_term, query_vector, k [, options_json])", f.Name())
	}
	return nil
}

func (f *HybridSearchTableFunc) Execute(ctx context.Context, args []Expr, env ExecEnv, row Row) (*ResultSet, error) {
	return f.executeRAG(ctx, args, env, row, nil)
}

func (f *HybridSearchTableFunc) executeRAG(ctx context.Context, args []Expr, env ExecEnv, row Row, projection *Select) (*ResultSet, error) {
	if err := f.ValidateArgs(args); err != nil {
		return nil, err
	}

	tableName, err := hybridStringArg(env, args[0], row, f.Name(), "table")
	if err != nil {
		return nil, err
	}
	vectorColumn, err := hybridStringArg(env, args[1], row, f.Name(), "vector_column")
	if err != nil {
		return nil, err
	}
	textColumn, err := hybridStringArg(env, args[2], row, f.Name(), "text_column")
	if err != nil {
		return nil, err
	}
	searchTerm, err := hybridStringArg(env, args[3], row, f.Name(), "search_term")
	if err != nil {
		return nil, err
	}

	tenant := env.tenant
	if tenant == "" {
		tenant = "default"
	}
	table, err := env.db.Get(tenant, tableName)
	if err != nil {
		return nil, fmt.Errorf("%s: table %q not found: %w", f.Name(), tableName, err)
	}
	vectorIdx, err := table.ColIndex(vectorColumn)
	if err != nil {
		return nil, fmt.Errorf("%s: vector column %q not found", f.Name(), vectorColumn)
	}
	if typ := table.Cols[vectorIdx].Type; typ != storage.VectorType && typ != storage.BlobType {
		return nil, fmt.Errorf("%s: column %q is not VECTOR or BLOB", f.Name(), vectorColumn)
	}
	if _, err := table.ColIndex(textColumn); err != nil {
		return nil, fmt.Errorf("%s: text column %q not found", f.Name(), textColumn)
	}

	var opts ragSearchOptions
	if len(args) == 7 {
		value, err := evalExpr(env, args[6], row)
		if err != nil {
			return nil, fmt.Errorf("%s options: %w", f.Name(), err)
		}
		if value != nil {
			raw, ok := value.(string)
			if !ok {
				return nil, fmt.Errorf("%s: options must be a JSON string, got %T", f.Name(), value)
			}
			if strings.TrimSpace(raw) != "" {
				opts, err = ragParseSearchOptions(raw)
				if err != nil {
					return nil, fmt.Errorf("%s: invalid options JSON: %w", f.Name(), err)
				}
			}
		}
	}

	// Positional arguments deliberately win over duplicate JSON properties:
	// one search term must drive both halves of this API.
	opts.TextColumn = textColumn
	opts.TextQuery = searchTerm
	if len(opts.KeyColumns) == 0 {
		for _, column := range table.Cols {
			if column.Constraint == storage.PrimaryKey {
				opts.KeyColumns = append(opts.KeyColumns, column.Name)
			}
		}
	}
	if len(opts.KeyColumns) == 0 {
		return nil, fmt.Errorf("%s: source table needs a PRIMARY KEY or options.key_columns for hybrid result fusion", f.Name())
	}
	for _, key := range opts.KeyColumns {
		if _, err := table.ColIndex(key); err != nil {
			return nil, fmt.Errorf("%s: key column %q not found", f.Name(), key)
		}
	}

	vecArgsParsed := vecSearchArgs{tableName: tableName, colName: vectorColumn}
	if err := vecArgsParsed.parseQuery(env, args[4], args[5], row); err != nil {
		return nil, fmt.Errorf("%s: %w", f.Name(), err)
	}
	result, err := ragSearchExecute(ctx, env, f, projection, vecArgsParsed, opts)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", f.Name(), err)
	}
	return result, nil
}

// The public hybrid API supplies SQL NULL for absent branch scores.
// Context expansion can omit these columns altogether.
func fillHybridScores(result *ResultSet) {
	for _, column := range result.Cols {
		key := strings.ToLower(column)
		if !slices.Contains(hybridScoreColumns, key) {
			continue
		}
		for _, row := range result.Rows {
			if _, ok := row[key]; !ok {
				row[key] = nil
			}
		}
	}
}

func hybridStringArg(env ExecEnv, expr Expr, row Row, function, argument string) (string, error) {
	value, err := evalExpr(env, expr, row)
	if err != nil {
		return "", fmt.Errorf("%s %s: %w", function, argument, err)
	}
	text, ok := value.(string)
	if !ok {
		return "", fmt.Errorf("%s: %s must be a string, got %T", function, argument, value)
	}
	if strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("%s: %s must not be empty", function, argument)
	}
	return text, nil
}

func init() {
	RegisterTableFunc(&HybridSearchTableFunc{name: "HYBRID_SEARCH"})
	RegisterTableFunc(&HybridSearchTableFunc{name: "VEC_HYBRID_SEARCH"})
}
