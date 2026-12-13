package engine

import (
	"context"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// With a projection, executeRAG returns source rows keyed exactly as
// SELECT and ORDER BY reference them. Public calls request the full schema.
type ragSearchFunction interface {
	TableFunction
	executeRAG(context.Context, []Expr, ExecEnv, Row, *Select) (*ResultSet, error)
}

// A nil result requests full materialization of the same ranked hits.
func projectRAGFused(table *storage.Table, fused []ragNativeCandidate, metric string, s *Select, fillMissing bool) []Row {
	var scratch [8]retrievalSourceColumn
	cols := bindRetrievalSourceColumns(table, s, scratch[:0], hybridScoreColumns, false)
	if cols == nil {
		return nil
	}
	// If a branch misses, HYBRID_SEARCH returns NULL unless a stored
	// column already supplies the value. RAG_SEARCH keeps absent keys
	// absent, including normal missing-column errors and suggestions.
	var needFTS, needVec bool
	for _, col := range cols {
		switch col.index {
		case ragSourceFTSRank, ragSourceFTSScore:
			needFTS = true
		case vecSourceRank, vecSourceDistance, vecSourceSimilarity:
			needVec = true
		default:
			continue
		}
		for _, stored := range table.Cols {
			if strings.EqualFold(stored.Name, hybridScoreColumns[-1-col.index]) {
				return nil
			}
		}
	}
	if !fillMissing && (needFTS || needVec) {
		for _, hit := range fused {
			if needFTS && hit.ftsRank == 0 || needVec && hit.vecRank == 0 {
				return nil
			}
		}
	}
	rows := make([]Row, len(fused))
	for i, hit := range fused {
		source := table.Rows[hit.rowIdx]
		row := make(Row, len(cols))
		for _, col := range cols {
			var value any
			switch col.index {
			case ragSourceRank:
				value = i + 1
			case ragSourceScore:
				value = hit.rrfScore
			case ragSourceFTSRank:
				if hit.ftsRank != 0 {
					value = hit.ftsRank
				}
			case ragSourceFTSScore:
				if hit.ftsRank != 0 {
					value = hit.ftsScore
				}
			case vecSourceRank, vecSourceDistance, vecSourceSimilarity:
				if hit.vecRank != 0 {
					value = vecProjectionValue(source, vecScoredRow{distance: hit.distance}, col.index, hit.vecRank, metric)
				}
			default:
				if col.index >= len(source) {
					return nil
				}
				value = source[col.index]
			}
			row[col.key] = value
		}
		rows[i] = row
	}
	return rows
}
