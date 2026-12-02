package engine

import (
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func canProjectRetrievalSearch(env ExecEnv, s *Select, fn TableFunction) bool {
	switch fn.(type) {
	case *VecSearchTableFunc, *VecTopKTableFunc, *VecSearchFilteredTableFunc,
		*FTSSearchTableFunc, *FTSSearchFilteredTableFunc:
	default:
		return false
	}
	if env.applyOuter != nil || len(s.Joins) != 0 || s.Where != nil || s.Pivot != nil ||
		s.Having != nil || len(s.GroupBy) != 0 || len(s.DistinctOn) != 0 || s.Union != nil {
		return false
	}
	for _, item := range s.Projs {
		if _, ok := item.Expr.(*VarRef); !ok || item.Star {
			return false
		}
	}
	return len(s.Projs) != 0
}

// resolveProjectedVecSearch serves explicit column lists, so even empty
// results have a known output schema. Reuse the same hits if name resolution
// needs the complete rows, for example to suggest a misspelled column.
func resolveProjectedVecSearch(env ExecEnv, s *Select, fn TableFunction) ([]Row, error) {
	var table *storage.Table
	var hits []vecScoredRow
	var metric string
	var err error
	if filtered, ok := fn.(*VecSearchFilteredTableFunc); ok {
		table, hits, metric, err = filtered.searchCandidates(env.ctx, s.From.TableFunc.Args, env, nil)
	} else {
		args, parseErr := vecParseArgs(env, s.From.TableFunc.Args, nil)
		if parseErr != nil {
			return nil, parseErr
		}
		metric = args.metric
		allowConcurrent := env.vectorReadRoot == s && len(s.CTEs) == 0
		if allowConcurrent {
			for _, arg := range s.From.TableFunc.Args {
				if _, ok := arg.(*Literal); !ok {
					allowConcurrent = false
					break
				}
			}
		}
		table, hits, err = findVecSearchCandidates(env.ctx, env, args, allowConcurrent)
	}
	if err != nil {
		return nil, err
	}
	if rows := projectVecSource(table, hits, metric, s); rows != nil {
		return rows, nil
	}
	return aliasRetrievalRows(fn, materializeVecCandidates(table, hits, metric), s.From.Alias), nil
}

type retrievalSourceColumn struct {
	key   string
	index int
}

const (
	vecSourceDistance = -1 - iota
	vecSourceSimilarity
	vecSourceRank
)

func projectVecSource(table *storage.Table, hits []vecScoredRow, metric string, s *Select) []Row {
	var scratch [8]retrievalSourceColumn
	cols := bindRetrievalSourceColumns(table, s, scratch[:0], []string{"_vec_distance", "_vec_similarity", "_vec_rank"}, false)
	if cols == nil {
		return nil
	}
	rows := make([]Row, 0, len(hits))
	for _, hit := range hits {
		if hit.rowIdx < 0 || hit.rowIdx >= len(table.Rows) {
			continue
		}
		source := table.Rows[hit.rowIdx]
		row := make(Row, len(cols))
		for _, col := range cols {
			switch col.index {
			case vecSourceDistance:
				row[col.key] = hit.distance
			case vecSourceSimilarity:
				row[col.key] = vecSimilarityFromDistance(metric, hit.distance)
			case vecSourceRank:
				row[col.key] = len(rows) + 1
			default:
				if col.index >= len(source) {
					// Keep the normal missing-column error and suggestions.
					return nil
				}
				row[col.key] = source[col.index]
			}
		}
		rows = append(rows, row)
	}
	return rows
}

func bindRetrievalSourceColumns(table *storage.Table, s *Select, cols []retrievalSourceColumn, metadata []string, requireLowercase bool) []retrievalSourceColumn {
	// A stored dotted column can collide with a name supplied by source
	// qualification. FTS materialization also retains original column case,
	// so it needs the general resolver for case-folded name collisions.
	for _, col := range table.Cols {
		if strings.Contains(col.Name, ".") || requireLowercase && strings.ToLower(col.Name) != col.Name {
			return nil
		}
	}
	var qualifier string
	if s.From.Alias != "" {
		qualifier = strings.ToLower(s.From.Alias) + "."
	}
	bind := func(key string) bool {
		for _, col := range cols {
			if col.key == key {
				return true
			}
		}
		name := strings.TrimPrefix(key, qualifier)
		index := -1 - slices.Index(metadata, name)
		if index == 0 {
			var err error
			index, err = table.ColIndex(name)
			if err != nil || index >= len(table.Cols) || strings.ToLower(table.Cols[index].Name) != name {
				return false
			}
		}
		cols = append(cols, retrievalSourceColumn{key: key, index: index})
		return true
	}
	for _, item := range s.Projs {
		ref := item.Expr.(*VarRef)
		key := ref.Lower
		if key == "" {
			key = strings.ToLower(ref.Name)
		}
		if !bind(key) {
			return nil
		}
	}
	// Output names take precedence over ORDER BY keys from the source.
orderKeys:
	for _, item := range s.OrderBy {
		key := strings.ToLower(item.Col)
		for i, projection := range s.Projs {
			if strings.ToLower(projName(projection, i)) == key {
				continue orderKeys
			}
		}
		if !bind(key) {
			return nil
		}
	}
	return cols
}
