package engine

import (
	"fmt"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func canProjectRetrievalSearch(env ExecEnv, s *Select, fn TableFunction) bool {
	switch fn.(type) {
	case *VecSearchTableFunc, *VecTopKTableFunc, *VecSearchFilteredTableFunc,
		*FTSSearchTableFunc, *FTSSearchFilteredTableFunc, *fts5SearchFunc, *GeoSearchTableFunc,
		ragSearchFunction:
	default:
		return false
	}
	if env.applyOuter != nil || len(s.Joins) != 0 || s.Where != nil || s.reshapesRows() ||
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
	table, hits, metric, err := projectedVecCandidates(env, s, fn)
	if err != nil {
		return nil, err
	}
	return projectedVecSourceRows(s, fn, table, hits, metric), nil
}

func projectedVecCandidates(env ExecEnv, s *Select, fn TableFunction) (*storage.Table, []vecScoredRow, string, error) {
	var table *storage.Table
	var hits []vecScoredRow
	var metric string
	var err error
	if filtered, ok := fn.(*VecSearchFilteredTableFunc); ok {
		table, hits, metric, err = filtered.searchCandidates(env.ctx, s.From.TableFunc.Args, env, nil, s)
	} else {
		args, parseErr := vecParseArgs(env, s.From.TableFunc.Args, nil)
		if parseErr != nil {
			return nil, nil, "", parseErr
		}
		args.projection = s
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
		table, hits, err = findVecSearchCandidates(env.ctx, env, args, vecCandidateOptions{compact: true, allowConcurrent: allowConcurrent})
	}
	return table, hits, metric, err
}

func projectedVecSourceRows(s *Select, fn TableFunction, table *storage.Table, hits []vecScoredRow, metric string) []Row {
	if rows := projectVecSource(table, hits, metric, s); rows != nil {
		return rows
	}
	return aliasRetrievalRows(fn, materializeVecCandidates(table, hits, metric), s.From.Alias)
}

type retrievalSourceColumn struct {
	key   string
	index int
}

const (
	vecSourceDistance = -1 - iota
	vecSourceSimilarity
	vecSourceRank
	ragSourceFTSRank
	ragSourceFTSScore
	ragSourceRank
	ragSourceScore
)

// bindRetrievalSourceColumns assigns negative indexes in this order.
// Vector-only searches expose the shared prefix.
var hybridScoreColumns = []string{
	"_vec_distance", "_vec_similarity", "_vec_rank",
	"_fts_rank", "_fts_score", "_rrf_rank", "_rrf_score",
}

var vecSourceMetadata = hybridScoreColumns[:3:3]

// SelectForRankedSearchColumns identifies projections that can use the
// search engine's rank order. Source columns are bound at execution time.
func SelectForRankedSearchColumns(s *Select) bool {
	return rankedSearchFunction(s) != nil
}

func rankedSearchFunction(s *Select) TableFunction {
	if s == nil || s.From.TableFunc == nil || s.From.Subquery != nil || s.Distinct || len(s.OrderBy) > 1 ||
		(s.Limit != nil && *s.Limit < 0) {
		return nil
	}
	fn, _ := GetTableFunc(s.From.TableFunc.Name)
	switch fn.(type) {
	case *VecSearchTableFunc, *VecTopKTableFunc, *VecSearchFilteredTableFunc,
		*FTSSearchTableFunc, *FTSSearchFilteredTableFunc, *fts5SearchFunc:
		if canProjectRetrievalSearch(ExecEnv{}, s, fn) {
			return fn
		}
	}
	return nil
}

// Project a page directly from ranked hits. If binding or ordering needs
// the general resolver, pass it the same hits without repeating the search.
func executeRankedSearch(env ExecEnv, s *Select, columns *ColumnarResultSet) (*ResultSet, []Row, bool, error) {
	if env.applyOuter != nil || env.triggerRow != nil {
		return nil, nil, false, nil
	}
	fn := rankedSearchFunction(s)
	if fn == nil {
		return nil, nil, false, nil
	}
	call := s.From.TableFunc
	if err := fn.ValidateArgs(call.Args); err != nil {
		return nil, nil, true, fmt.Errorf("%s: %v", call.Name, err)
	}
	var table *storage.Table
	var hits rankedSearchRows
	var err error
	switch fn.(type) {
	case *FTSSearchTableFunc, *FTSSearchFilteredTableFunc, *fts5SearchFunc:
		hits.text = true
		table, hits.fts, err = projectedFTSCandidates(env, s, fn)
	default:
		table, hits.vectors, hits.metric, err = projectedVecCandidates(env, s, fn)
	}
	if err != nil {
		return nil, nil, true, err
	}
	result, ok, err := hits.project(env, s, table, columns)
	if ok || err != nil {
		return result, nil, true, err
	}
	if hits.text {
		return nil, projectedFTSSourceRows(s, fn, table, hits.fts), true, nil
	}
	return nil, projectedVecSourceRows(s, fn, table, hits.vectors, hits.metric), true, nil
}

// Keep the native hit slices, including the distinction between an empty
// full-text result and an empty vector result when binding score columns.
type rankedSearchRows struct {
	text    bool
	fts     []ftsScored
	vectors []vecScoredRow
	metric  string
}

func (hits *rankedSearchRows) rowID(i int) int {
	if hits.text {
		return hits.fts[i].rowIdx
	}
	return hits.vectors[i].rowIdx
}

func (hits *rankedSearchRows) value(row []any, i, index int) any {
	if hits.text {
		return ftsProjectionValue(row, hits.fts[i], index, i+1)
	}
	return vecProjectionValue(row, hits.vectors[i], index, i+1, hits.metric)
}

func (hits *rankedSearchRows) orderedBy(index int, desc bool) bool {
	if hits.text {
		return desc && index == ftsSourceScore || !desc && index == ftsSourceRank
	}
	return desc && index == vecSourceSimilarity || !desc && (index == vecSourceRank || index == vecSourceDistance)
}

// Reverse score order by group. The general SQL sort preserves the original
// rank within ties, including when OFFSET or LIMIT splits a group.
func (hits *rankedSearchRows) vectorTieBounds(i, column int) (int, int) {
	value := func(pos int) float64 {
		d := hits.vectors[pos].distance
		if column == vecSourceSimilarity {
			return vecSimilarityFromDistance(hits.metric, d)
		}
		return d
	}
	key := value(i)
	lo, hi := i, i+1
	for lo > 0 && value(lo-1) == key {
		lo--
	}
	for hi < len(hits.vectors) && value(hi) == key {
		hi++
	}
	return lo, hi
}

func (hits *rankedSearchRows) project(env ExecEnv, s *Select, table *storage.Table, columns *ColumnarResultSet) (*ResultSet, bool, error) {
	metadata, count := vecSourceMetadata, len(hits.vectors)
	if hits.text {
		metadata, count = ftsSourceMetadata, len(hits.fts)
	}
	var scratch [8]retrievalSourceColumn
	bound := bindRetrievalSourceColumns(table, s, scratch[:0], metadata, hits.text)
	if bound == nil {
		return nil, false, nil
	}
	var projectionScratch [8]retrievalSourceColumn
	projections := projectionScratch[:0]
	names := make([]string, 0, len(s.Projs))
	maxSourceIndex := -1
	for i, item := range s.Projs {
		ref := item.Expr.(*VarRef)
		key := ref.Lower
		if key == "" {
			key = strings.ToLower(ref.Name)
		}
		if key == "" {
			return nil, false, nil
		}
		pos := slices.IndexFunc(bound, func(col retrievalSourceColumn) bool { return col.key == key })
		index := bound[pos].index
		name := projName(item, i)
		output := strings.ToLower(name)
		if slices.ContainsFunc(projections, func(col retrievalSourceColumn) bool { return col.key == output }) {
			return nil, false, nil
		}
		maxSourceIndex = max(maxSourceIndex, index)
		names = append(names, name)
		projections = append(projections, retrievalSourceColumn{key: output, index: index})
	}
	var reverseKey int
	if len(s.OrderBy) == 1 {
		order := s.OrderBy[0]
		key := strings.ToLower(order.Col)
		matchesOrder := func(col retrievalSourceColumn) bool { return col.key == key }
		projected := slices.IndexFunc(projections, matchesOrder)
		var col retrievalSourceColumn
		if projected >= 0 {
			col = projections[projected]
		} else if pos := slices.IndexFunc(bound, matchesOrder); pos >= 0 {
			col = bound[pos]
		} else {
			return nil, false, nil
		}
		if !hits.orderedBy(col.index, order.Desc) {
			if hits.text || !hits.orderedBy(col.index, !order.Desc) {
				return nil, false, nil
			}
			reverseKey = col.index
		}
		// Row-shaped results also carry an unprojected ORDER BY key.
		if projected < 0 && columns == nil {
			projections = append(projections, col)
		}
	}
	// The general executor validates all hits before LIMIT/OFFSET. Check
	// legacy rows with missing cells even if they fall outside the page.
	for i := range count {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		id := hits.rowID(i)
		if uint(id) >= uint(len(table.Rows)) || maxSourceIndex >= len(table.Rows[id]) {
			return nil, false, nil
		}
	}
	start, end := 0, count
	if s.Offset != nil {
		start = min(end, max(0, *s.Offset))
	}
	if s.Limit != nil {
		end = start + min(end-start, *s.Limit)
	}
	var result *ResultSet
	if columns != nil {
		*columns = newColumnarResult(names, end-start)
		columns.RowCount = end - start
	} else {
		result = &ResultSet{Cols: names, Rows: make([]Row, 0, end-start)}
	}
	lo, hi := count, count
	for pos := start; pos < end; pos++ {
		if (pos-start)&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		i := pos
		if reverseKey != 0 {
			i = count - 1 - pos
			if reverseKey != vecSourceRank {
				if i < lo {
					lo, hi = hits.vectorTieBounds(i, reverseKey)
				}
				i = lo + (hi - 1 - i)
			}
		}
		source := table.Rows[hits.rowID(i)]
		if columns != nil {
			for c, col := range projections {
				columns.Values[c] = append(columns.Values[c], hits.value(source, i, col.index))
			}
			continue
		}
		row := make(Row, len(projections))
		for _, col := range projections {
			row[col.key] = hits.value(source, i, col.index)
		}
		result.Rows = append(result.Rows, row)
	}
	return result, true, nil
}

func vecProjectionValue(source []any, hit vecScoredRow, index, rank int, metric string) any {
	switch index {
	case vecSourceDistance:
		return hit.distance
	case vecSourceSimilarity:
		return vecSimilarityFromDistance(metric, hit.distance)
	case vecSourceRank:
		return rank
	default:
		return source[index]
	}
}

func projectVecSource(table *storage.Table, hits []vecScoredRow, metric string, s *Select) []Row {
	var scratch [8]retrievalSourceColumn
	cols := bindRetrievalSourceColumns(table, s, scratch[:0], vecSourceMetadata, false)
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
			if col.index >= len(source) {
				// Keep the normal missing-column error and suggestions.
				return nil
			}
			row[col.key] = vecProjectionValue(source, hit, col.index, len(rows)+1, metric)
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
