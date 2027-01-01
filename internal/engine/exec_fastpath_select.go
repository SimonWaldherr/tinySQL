// Fast path for a single-table SELECT: an unfiltered scan, a filtered scan, and
// an ordered scan that degenerates to a bounded top-N heap when LIMIT is
// present. The float-keyed variant keeps the sort key unboxed.
package engine

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/engine/search"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func executeSimpleSelectFastPath(env ExecEnv, s *Select, columns *ColumnarResultSet) (*ResultSet, bool, error) {
	var plan *simpleSelectPlan
	if p := env.driverPage; p != nil && columns == &p.Columns {
		plan = &p.plan
	} else {
		plan = new(simpleSelectPlan)
	}
	ok, err := buildSimpleSelectPlanInto(plan, env, s)
	if !ok || err != nil {
		return nil, ok, err
	}
	if s.Distinct {
		// Ordered DISTINCT may sort only projected keys after deduplication.
		// Non-projected ordering and colliding output names retain the general path.
		if !distinctProjectionsSafe(plan.projs) || !distinctOrderProjected(plan) {
			return nil, false, nil
		}
		return executeSimpleSelectDistinctFastPath(env, plan)
	}
	if plan.pagedSource != nil {
		if columns != nil && sequenceProjections(plan.projs) {
			page := plan.pagedSource.sequence
			if env.sequenceCursor != nil {
				var cursor *SequenceCursor
				if page != nil {
					cursor = page.cursor(env, plan, nil)
				} else if cursor, err = selectSequenceCursor(env, plan); err != nil {
					return nil, true, err
				}
				if cursor != nil {
					*env.sequenceCursor = cursor
					columns.Cols = slices.Clone(plan.outputCols)
					return nil, true, cursor.Read(env.ctx, columns)
				}
			}
			if page != nil {
				return nil, true, page.read(env, plan, columns)
			}
		}
		if err := readPagedSelect(env, plan); err != nil {
			return nil, true, err
		}
	}
	if plan.limit != nil && *plan.limit == 0 {
		return &ResultSet{Cols: plan.outputCols, Rows: []Row{}}, true, nil
	}
	if len(plan.orderBy) > 0 {
		if columns != nil && (!SelectForOrderedColumns(s) || !columnarProjections(plan.projs, true)) {
			columns = nil
		}
		return executeSimpleSelectOrderedFastPath(env, plan, columns)
	}
	if plan.where == nil && plan.rowIDs == nil {
		return executeSimpleSelectUnfilteredFastPath(env, plan)
	}

	if _, err := narrowIntegerRange(env, plan, true); err != nil {
		return nil, true, err
	}
	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/PROJECT", "raw filtered scan")
		defer scanPhase.finish(-1)
	}
	initialCap := simpleSelectInitialCap(plan)
	if plan.limit != nil && *plan.limit >= 0 {
		initialCap = min(initialCap, *plan.limit)
	}
	capacityHint := initialCap
	// LIMIT bounds output but does not predict how many rows pass WHERE.
	// Start with a small result buffer for scans with a residual predicate.
	if plan.where != nil && !plan.filterFullyCovered {
		initialCap = min(initialCap, 64)
	}
	outRows := make([]Row, 0, initialCap)
	offset := 0
	if plan.offset != nil && *plan.offset > 0 {
		offset = *plan.offset
	}
	minSkippedWidth := 0
	if offset > 0 {
		for _, p := range plan.projs {
			if p.colIdx < 0 {
				minSkippedWidth = -1
				break
			}
			minSkippedWidth = max(minSkippedWidth, p.colIdx+1)
		}
	}
	var skippedValues []any
	matched := 0

	rows := simplePlanRows(plan)
	rowIDs := plan.rowIDs
	rowCount := len(rows)
	if rowIDs != nil {
		rowCount = len(rowIDs)
	}
	// Simple SELECT planning supplies a compiled predicate. An exact seek
	// can omit it when the index has already checked the entire WHERE clause.
	filter := plan.filter
	if plan.filterFullyCovered {
		filter = nil
	}
	for i := 0; i < rowCount; i++ {
		var raw []any
		if rowIDs == nil {
			raw = rows[i]
		} else {
			rowID := rowIDs[i]
			if rowID < 0 || rowID >= len(rows) {
				return nil, true, fmt.Errorf("index %q returned invalid row id %d", plan.indexName, rowID)
			}
			raw = rows[rowID]
		}
		// Check context cancellation every 64 rows to reduce channel-select overhead.
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		if filter != nil {
			match, err := filter(raw)
			if err != nil {
				return nil, true, err
			}
			if !match {
				continue
			}
		}
		if matched < offset {
			// Direct column reads need only a width check on discarded rows.
			// Keep the original projection order for expressions and short rows.
			if minSkippedWidth < 0 || len(raw) < minSkippedWidth {
				if skippedValues == nil {
					skippedValues = make([]any, len(plan.projs))
				}
				if err := projectRawValues(plan, raw, skippedValues); err != nil {
					return nil, true, err
				}
			}
		} else {
			out, err := projectRawRow(plan, raw)
			if err != nil {
				return nil, true, err
			}
			outRows = append(outRows, out)
			// At least half of the first 128 candidates matched: use the
			// original bounded estimate once, avoiding repeated growth on
			// dense scans while sparse scans keep their small buffer.
			if len(outRows) == 64 && i < 128 && capacityHint > 64 {
				outRows = slices.Grow(outRows, capacityHint-len(outRows))
			}
		}
		matched++
		if plan.limit != nil && len(outRows) >= *plan.limit {
			break
		}
	}

	scanPhase.finish(int64(len(outRows)))
	return &ResultSet{Cols: plan.outputCols, Rows: outRows}, true, nil
}

// distinctOrderProjected ensures materialized distinct rows contain every
// ORDER BY key. Expressions already resolved to a SELECT alias qualify too.
func distinctOrderProjected(plan *simpleSelectPlan) bool {
	for _, order := range plan.orderBy {
		key := strings.ToLower(order.Col)
		found := false
		for _, proj := range plan.projs {
			if proj.key == key {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// executeSimpleSelectDistinctFastPath deduplicates projected raw values before
// materializing results. Eligible ORDER BY keys sort only the distinct rows.
//
// DISTINCT previously disqualified the raw fast path outright
// (simpleSelectEligible), so the general path materialized a Row map for every
// *source* row and only then collapsed duplicates in distinctRows. For the
// shape DISTINCT is normally written for — few distinct values over many rows,
// e.g. SELECT DISTINCT status FROM events — that is one map allocation per
// scanned row to produce a handful of output rows. Hashing the projected values
// first means a map is built only for a row that actually survives, so the
// allocation count follows the size of the *result* rather than the table.
//
// The dedup key is byte-identical to distinctRows' (see appendDistinctKey), and
// first-occurrence-wins ordering is preserved, so the returned rows match the
// general path exactly.
//
// LIMIT/OFFSET are applied here against distinct rows, because a fast path
// returns straight to executeSelect's caller and the general tail never runs.
// Counting distinct rows (not scanned rows) is what makes that correct, and it
// also lets an unordered LIMIT stop once enough distinct rows exist.
func executeSimpleSelectDistinctFastPath(env ExecEnv, plan *simpleSelectPlan) (*ResultSet, bool, error) {
	if plan.limit != nil && *plan.limit == 0 {
		return &ResultSet{Cols: plan.outputCols, Rows: []Row{}}, true, nil
	}

	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/PROJECT/DISTINCT", "raw distinct scan")
		defer scanPhase.finish(-1)
	}
	offset := 0
	if plan.offset != nil && *plan.offset > 0 {
		offset = *plan.offset
	}

	seen := make(map[string]struct{})
	var seenScalar map[any]struct{}
	var seenText map[string]struct{}
	var seenFloat map[uint64]struct{}
	vals := make([]any, len(plan.projs))
	// key is reused across rows; seen[string(key)] is a zero-allocation lookup,
	// so a string is only materialized for a genuinely new row — the same
	// trick distinctRows uses.
	key := make([]byte, 0, 64)
	var outRows []Row
	distinctCount := 0

	visit := func(_ int, raw []any) (bool, error) {
		match := plan.filterFullyCovered
		if !match {
			var err error
			if plan.filter != nil {
				match, err = plan.filter(raw)
			} else {
				match, err = evalRawWhere(plan, raw)
			}
			if err != nil {
				return false, err
			}
		}
		if !match {
			return true, nil
		}

		if err := projectRawValues(plan, raw, vals); err != nil {
			return false, err
		}
		var scalar any
		var scalarOK, isText, isFloat bool
		var text string
		var real float64
		if len(vals) == 1 {
			text, isText = vals[0].(string)
			real, isFloat = vals[0].(float64)
			scalar, scalarOK = scalarDistinctKey(vals[0])
		}
		if isText {
			if _, dup := seenText[text]; dup {
				return true, nil
			}
			if seenText == nil {
				seenText = make(map[string]struct{})
			}
			seenText[text] = struct{}{}
		} else if isFloat {
			key := distinctFloatKey(real)
			if _, dup := seenFloat[key]; dup {
				return true, nil
			}
			if seenFloat == nil {
				seenFloat = make(map[uint64]struct{})
			}
			seenFloat[key] = struct{}{}
		} else if scalarOK {
			if _, dup := seenScalar[scalar]; dup {
				return true, nil
			}
			if seenScalar == nil {
				seenScalar = make(map[any]struct{})
			}
			seenScalar[scalar] = struct{}{}
		} else {
			key = appendDistinctKey(key[:0], vals)
			if _, dup := seen[string(key)]; dup {
				return true, nil
			}
			seen[string(key)] = struct{}{}
		}

		distinctCount++
		if len(plan.orderBy) == 0 && distinctCount <= offset {
			return true, nil
		}
		if plan.pagedSource != nil {
			for i, value := range vals {
				vals[i] = clonePagedValue(value)
			}
		}
		outRows = append(outRows, rowFromProjectedValues(plan, vals))
		return plan.limit == nil || len(plan.orderBy) != 0 || len(outRows) < *plan.limit, nil
	}

	if source := plan.pagedSource; source != nil {
		columns, _ := pagedSelectColumns(plan, true)
		backend := env.db.Backend().(*storage.PagedIndexBackend)
		if err := backend.ScanProjectedRows(env.ctx, source.tenant, source.table, columns, visit); err != nil {
			return nil, true, err
		}
	} else {
		rows := simplePlanRows(plan)
		rowCount := len(rows)
		if plan.rowIDs != nil {
			rowCount = len(plan.rowIDs)
		}

		for i := 0; i < rowCount; i++ {
			rowID := i
			if plan.rowIDs != nil {
				rowID = plan.rowIDs[i]
			}
			if rowID < 0 || rowID >= len(rows) {
				return nil, true, fmt.Errorf("index %q returned invalid row id %d", plan.indexName, rowID)
			}
			if i&63 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return nil, true, err
				}
			}
			raw := rows[rowID]

			more, err := visit(rowID, raw)
			if err != nil {
				return nil, true, err
			}
			if !more {
				break
			}
		}
	}
	scanPhase.finish(int64(len(outRows)))
	if len(plan.orderBy) > 0 {
		var sortPhase *queryPhase
		if env.profile != nil {
			_, sortPhase = startQueryPhase(env, "SORT", "order distinct results")
		}
		outRows = applySortOrderWithLimit(plan.orderBy, outRows, plan.limit, plan.offset)
		sortPhase.finish(int64(len(outRows)))
		outRows = applyOffsetLimit(&Select{Limit: plan.limit, Offset: plan.offset}, outRows)
	}
	if outRows == nil {
		outRows = []Row{}
	}
	return &ResultSet{Cols: plan.outputCols, Rows: outRows}, true, nil
}

// executeSimpleSelectUnfilteredFastPath applies LIMIT/OFFSET before row
// projection for an unfiltered table scan. SQL applies OFFSET after filtering,
// so this shortcut is deliberately restricted to a scan with no WHERE clause
// and no index RowID set. In the common pagination shape this avoids building
// and then discarding one Row map for every skipped row.
func executeSimpleSelectUnfilteredFastPath(env ExecEnv, plan *simpleSelectPlan) (*ResultSet, bool, error) {
	rows := simplePlanRows(plan)
	// The generic scan checks the context on its first source row, even when
	// LIMIT/OFFSET would ultimately discard all rows. Preserve that
	// cancellation behavior before returning an empty page.
	if len(rows) > 0 {
		if err := checkCtx(env.ctx); err != nil {
			return nil, true, err
		}
	}
	if plan.limit != nil && *plan.limit == 0 {
		return &ResultSet{Cols: plan.outputCols, Rows: []Row{}}, true, nil
	}

	start := 0
	if plan.offset != nil && *plan.offset > 0 {
		start = *plan.offset
	}
	if start >= len(rows) {
		return &ResultSet{Cols: plan.outputCols, Rows: []Row{}}, true, nil
	}
	end := len(rows)
	if plan.limit != nil && *plan.limit < end-start {
		end = start + *plan.limit
	}
	return projectSequentialRawPage(env, plan, rows, nil, start, 1, end-start, "raw unfiltered page")
}

func projectSequentialRawPage(env ExecEnv, plan *simpleSelectPlan, rows [][]any, out *ColumnarResultSet, first, step, count int, detail string) (*ResultSet, bool, error) {
	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/PROJECT", detail)
		defer scanPhase.finish(-1)
	}
	if out != nil {
		err := projectSequentialRawColumns(env.ctx, plan, rows, out, first, step, count)
		if err == nil {
			scanPhase.finish(int64(count))
		}
		return nil, true, err
	}
	outRows := make([]Row, 0, count)
	for i := range count {
		// The caller checked the context before choosing the page.
		if i > 0 && i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		row, err := projectRawRow(plan, rows[first])
		if err != nil {
			return nil, true, err
		}
		outRows = append(outRows, row)
		first += step
	}
	scanPhase.finish(int64(count))
	return &ResultSet{Cols: plan.outputCols, Rows: outRows}, true, nil
}

type orderedRawRow struct {
	idx  int // original scan position, retained across heap swaps
	raw  []any
	key  any
	keys []any
}

// floatOrderedRawRow keeps only the ordered bits and original scan position.
// Projection fetches the source row after the sort or bounded heap is done.
type floatOrderedRawRow struct {
	idx int
	key uint64
}

// simpleFloatOrderColumn recognizes the common shape
//
//	SELECT ... FROM t ORDER BY float_column [ASC|DESC] [LIMIT n] [OFFSET m]
//
// without a WHERE clause or index RowID set. The schema test avoids an extra
// table scan for non-float ORDER BY queries; the caller still checks the raw
// values, because direct storage callers may bypass SQL coercion.
func simpleFloatOrderColumn(plan *simpleSelectPlan) (int, bool) {
	if plan == nil || plan.table == nil || plan.where != nil || plan.rowIDs != nil ||
		len(plan.orderBy) != 1 || len(plan.orderExprs) != 1 {
		return 0, false
	}
	ref, ok := plan.orderExprs[0].(*VarRef)
	if !ok {
		return 0, false
	}
	idx, ok := plan.colIndex[strings.ToLower(ref.Name)]
	if !ok || idx < 0 || idx >= len(plan.table.Cols) {
		return 0, false
	}
	switch plan.table.Cols[idx].Type {
	case storage.Float64Type, storage.FloatType:
		return idx, true
	default:
		return 0, false
	}
}

// executeSimpleSelectFloatOrderedTopN performs the verified float-only
// variant of the ordered raw fast path. It uses the same float key order
// as the generic sorter.
func executeSimpleSelectFloatOrderedTopN(env ExecEnv, plan *simpleSelectPlan, sourceRows [][]any, column, keepCount int, fullSort bool) (*ResultSet, error) {
	var scanPhase *queryPhase
	if env.profile != nil {
		operation := "SCAN/TOP-N"
		if fullSort {
			operation = "SCAN"
		}
		_, scanPhase = startQueryPhase(env, operation, "raw float ordering")
		defer scanPhase.finish(-1)
	}
	capacity := simpleSelectInitialCap(plan)
	if fullSort {
		capacity = len(sourceRows)
	}
	topRows := floatOrderedRawRowHeap{
		desc:  plan.orderBy[0].Desc,
		items: make([]floatOrderedRawRow, 0, capacity),
	}
	// Keep the mode branch outside the row loop: small pages retain their
	// original heap loop without an extra condition for every source row.
	if fullSort {
		for i, raw := range sourceRows {
			if i&63 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return nil, err
				}
			}
			topRows.items = append(topRows.items, floatOrderedRawRow{key: orderedFloatKey(raw[column].(float64)), idx: i})
		}
	} else {
		for i, raw := range sourceRows {
			if i&63 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return nil, err
				}
			}
			topRows.pushBounded(floatOrderedRawRow{key: orderedFloatKey(raw[column].(float64)), idx: i}, keepCount)
		}
	}

	rows := topRows.items
	scanPhase.finish(int64(len(rows)))
	var sortPhase *queryPhase
	if env.profile != nil {
		_, sortPhase = startQueryPhase(env, "SORT", "order retained float candidates")
	}
	order := floatOrderedRawRowsAsc{desc: topRows.desc, items: rows}
	if fullSort {
		// Validated keys form a total order, with scan position breaking ties.
		sort.Sort(order)
	} else {
		sort.Stable(order)
	}
	sortPhase.finish(int64(len(rows)))
	start := 0
	if plan.offset != nil && *plan.offset > 0 {
		start = *plan.offset
	}
	if start > len(rows) {
		return &ResultSet{Cols: plan.outputCols, Rows: []Row{}}, nil
	}
	rows = rows[start:]
	if plan.limit != nil && *plan.limit < len(rows) {
		rows = rows[:*plan.limit]
	}

	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "materialize ordered page")
		defer projectPhase.finish(-1)
	}
	outRows := make([]Row, 0, len(rows))
	for _, item := range rows {
		out, err := projectRawRow(plan, sourceRows[item.idx])
		if err != nil {
			return nil, err
		}
		outRows = append(outRows, out)
	}
	projectPhase.finish(int64(len(outRows)))
	return &ResultSet{Cols: plan.outputCols, Rows: outRows}, nil
}

type rawFloatScorer func([]any) (float64, error)

// simpleFloatOrderScorer compiles numeric full-text/vector scoring expressions
// used by ORDER BY ... LIMIT into an unboxed float64 evaluator. The generic
// expression path returns `any`, which makes every candidate score escape to
// the heap even though the bounded top-N heap only needs a number.
func simpleFloatOrderScorer(plan *simpleSelectPlan) (rawFloatScorer, bool) {
	if plan == nil || plan.limit == nil || len(plan.orderExprs) != 1 {
		return nil, false
	}
	call, ok := plan.orderExprs[0].(*FuncCall)
	if !ok || len(call.Args) < 2 {
		return nil, false
	}
	ref, ok := call.Args[0].(*VarRef)
	if !ok {
		return nil, false
	}
	col, ok := plan.colIndex[strings.ToLower(ref.Name)]
	if !ok {
		return nil, false
	}

	switch call.Name {
	case "FTS_RANK", "BM25":
		query, ok := call.Args[1].(*Literal)
		if !ok {
			return nil, false
		}
		queryText, ok := query.Val.(string)
		if !ok {
			return nil, false
		}
		node := parseCachedFTSQuery(queryText)
		terms, supported := ftsLiteralORTerms(node)
		if !supported {
			return nil, false
		}
		counts := make([]int, len(terms))
		return func(raw []any) (float64, error) {
			if col >= len(raw) || raw[col] == nil {
				return 0, nil
			}
			return ftsLiteralTermsRank(ftsValueToString(raw[col]), terms, counts), nil
		}, true

	case "VEC_DOT", "VEC_DOT_PRODUCT", "VEC_INNER_PRODUCT", "VEC_COSINE_SIMILARITY", "VEC_COSINE_DISTANCE",
		"VEC_L2_DISTANCE", "VEC_EUCLIDEAN_DISTANCE", "VEC_MANHATTAN_DISTANCE", "VEC_L1_DISTANCE", "VEC_HAMMING_DISTANCE":
		if len(call.Args) != 2 {
			return nil, false
		}
		query, ok := call.Args[1].(*Literal)
		if !ok {
			return nil, false
		}
		// This scorer is prepared for each execution, after parameter binding.
		// Decode constant JSON/[]any inputs once rather than for every row.
		// Failed conversions retain row-time argument/error ordering.
		queryVec, err := vecFromValue(query.Val)
		if err != nil {
			return nil, false
		}
		name := call.Name
		switch name {
		case "VEC_DOT_PRODUCT", "VEC_INNER_PRODUCT":
			name = "VEC_DOT"
		case "VEC_EUCLIDEAN_DISTANCE":
			name = "VEC_L2_DISTANCE"
		case "VEC_L1_DISTANCE":
			name = "VEC_MANHATTAN_DISTANCE"
		}
		var queryPositive []bool
		if name == "VEC_HAMMING_DISTANCE" {
			queryPositive = make([]bool, len(queryVec))
			for i, value := range queryVec {
				queryPositive[i] = value > 0
			}
		}
		return func(raw []any) (float64, error) {
			if col >= len(raw) {
				return 0, fmt.Errorf("column %q is out of range", ref.Name)
			}
			vec, err := vecFromValue(raw[col])
			if err != nil {
				return 0, fmt.Errorf("%s arg1: %w", name, err)
			}
			if len(vec) != len(queryVec) {
				return 0, fmt.Errorf("%s: dimension mismatch %d vs %d", name, len(vec), len(queryVec))
			}
			switch name {
			case "VEC_DOT":
				return search.VectorDot(vec, queryVec), nil
			case "VEC_COSINE_SIMILARITY", "VEC_COSINE_DISTANCE":
				sim, err := cosineSimilarity(vec, queryVec)
				if err != nil {
					return 0, fmt.Errorf("%s: %w", name, err)
				}
				if name == "VEC_COSINE_DISTANCE" {
					return 1 - sim, nil
				}
				return sim, nil
			case "VEC_L2_DISTANCE":
				return math.Sqrt(search.VectorL2Squared(vec, queryVec)), nil
			case "VEC_MANHATTAN_DISTANCE":
				return search.VectorL1Distance(vec, queryVec), nil
			default:
				count := 0
				for i, positive := range queryPositive {
					if (vec[i] > 0) != positive {
						count++
					}
				}
				return float64(count), nil
			}
		}, true
	}
	return nil, false
}

func executeSimpleSelectFloatScoredTopN(env ExecEnv, plan *simpleSelectPlan, sourceRows [][]any, rowCount, keepCount int, score rawFloatScorer) (*ResultSet, error) {
	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER/TOP-N", "raw floating-point scoring")
		defer scanPhase.finish(-1)
	}
	topRows := floatOrderedRawRowHeap{
		desc:  plan.orderBy[0].Desc,
		items: make([]floatOrderedRawRow, 0, simpleSelectInitialCap(plan)),
	}
	for i := 0; i < rowCount; i++ {
		rowID := i
		if plan.rowIDs != nil {
			rowID = plan.rowIDs[i]
		}
		if rowID < 0 || rowID >= len(sourceRows) {
			return nil, fmt.Errorf("index %q returned invalid row id %d", plan.indexName, rowID)
		}
		raw := sourceRows[rowID]
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, err
			}
		}
		var match bool
		var err error
		if plan.filter != nil {
			match, err = plan.filter(raw)
		} else {
			match, err = evalRawWhere(plan, raw)
		}
		if err != nil {
			return nil, err
		}
		if !match {
			continue
		}
		key, err := score(raw)
		if err != nil {
			return nil, err
		}
		topRows.pushBounded(floatOrderedRawRow{key: orderedFloatKey(key), idx: i}, keepCount)
	}

	rows := topRows.items
	scanPhase.finish(int64(len(rows)))
	var sortPhase *queryPhase
	if env.profile != nil {
		_, sortPhase = startQueryPhase(env, "SORT", "order retained float candidates")
	}
	sort.Stable(floatOrderedRawRowsAsc{desc: topRows.desc, items: rows})
	sortPhase.finish(int64(len(rows)))
	start := 0
	if plan.offset != nil && *plan.offset > 0 {
		start = *plan.offset
	}
	if start > len(rows) {
		return &ResultSet{Cols: plan.outputCols, Rows: []Row{}}, nil
	}
	rows = rows[start:]
	if *plan.limit < len(rows) {
		rows = rows[:*plan.limit]
	}
	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "materialize ordered page")
		defer projectPhase.finish(-1)
	}
	outRows := make([]Row, 0, len(rows))
	for _, item := range rows {
		rowID := item.idx
		if plan.rowIDs != nil {
			rowID = plan.rowIDs[rowID]
		}
		out, err := projectRawRow(plan, sourceRows[rowID])
		if err != nil {
			return nil, err
		}
		outRows = append(outRows, out)
	}
	projectPhase.finish(int64(len(outRows)))
	return &ResultSet{Cols: plan.outputCols, Rows: outRows}, nil
}

type floatOrderedRawRowHeap struct {
	desc  bool
	items []floatOrderedRawRow
}

func (h floatOrderedRawRowHeap) less(i, j int) bool {
	// The heap root is the worst retained row, hence the reversed comparison.
	a, b := h.items[i].key, h.items[j].key
	if a < b {
		return h.desc
	}
	if a > b {
		return !h.desc
	}
	return h.items[i].idx > h.items[j].idx
}

func (h floatOrderedRawRowHeap) swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
}

func (h *floatOrderedRawRowHeap) pushBounded(item floatOrderedRawRow, keepCount int) {
	if len(h.items) < keepCount {
		h.items = append(h.items, item)
		for j := len(h.items) - 1; j > 0; {
			i := (j - 1) / 2
			if !h.less(j, i) {
				break
			}
			h.swap(i, j)
			j = i
		}
		return
	}
	// Equal keys keep the incumbent's earlier scan position.
	if h.desc {
		if item.key <= h.items[0].key {
			return
		}
	} else {
		if item.key >= h.items[0].key {
			return
		}
	}
	h.items[0] = item
	for i, n := 0, len(h.items); ; {
		left := 2*i + 1
		if left >= n {
			return
		}
		child := left
		if right := left + 1; right < n && h.less(right, left) {
			child = right
		}
		if !h.less(child, i) {
			return
		}
		h.swap(i, child)
		i = child
	}
}

// floatOrderedRawRowsAsc adapts a []floatOrderedRawRow slice to sort.Interface
// with a concrete Swap, avoiding the reflect.Swapper-based Swap that
// sort.Slice/SliceStable builds for element types it doesn't special-case
// (see orderedRawRowsAsc below for the same fix on the more expensive
// generic path).
type floatOrderedRawRowsAsc struct {
	desc  bool
	items []floatOrderedRawRow
}

func (s floatOrderedRawRowsAsc) Len() int { return len(s.items) }
func (s floatOrderedRawRowsAsc) Less(i, j int) bool {
	a, b := s.items[i].key, s.items[j].key
	if a < b {
		return !s.desc
	}
	if a > b {
		return s.desc
	}
	return s.items[i].idx < s.items[j].idx
}
func (s floatOrderedRawRowsAsc) Swap(i, j int) { s.items[i], s.items[j] = s.items[j], s.items[i] }

func executeSimpleSelectOrderedFastPath(env ExecEnv, plan *simpleSelectPlan, out *ColumnarResultSet) (*ResultSet, bool, error) {
	if plan.limit != nil && *plan.limit == 0 {
		return &ResultSet{Cols: plan.outputCols, Rows: []Row{}}, true, nil
	}
	sourceRows := simplePlanRows(plan)
	if plan.orderedIndexPage {
		if plan.rows != nil && plan.rowIDs == nil {
			return projectSequentialRawPage(env, plan, sourceRows, out, 0, 1, len(sourceRows), "ordered key page")
		}
		return projectOrderedIndexPage(env, plan, sourceRows, out)
	}
	if rs, ok, err := executePhysicalIntegerPage(env, plan, sourceRows, out); ok || err != nil {
		return rs, ok, err
	}
	rowCount := len(sourceRows)
	if plan.rowIDs != nil {
		rowCount = len(plan.rowIDs)
	}

	keepCount := -1
	if plan.limit != nil {
		keepCount = boundedLimitRows(plan.limit, plan.offset, rowCount)
	}
	fullSort, err := preferFullRawSort(env, plan, sourceRows, keepCount)
	if err != nil {
		return nil, true, err
	}
	if scorer, ok := simpleFloatOrderScorer(plan); ok && keepCount > 0 {
		rs, err := executeSimpleSelectFloatScoredTopN(env, plan, sourceRows, rowCount, keepCount, scorer)
		return rs, true, err
	}
	if column, ok := simpleFloatOrderColumn(plan); ok {
		// Verify storage values before entering the unboxed path. SQL INSERT
		// coercion makes this true for normal FLOAT/FLOAT64 tables; direct
		// storage callers can still provide NULL or a different Go type, which
		// must follow generic SQL ordering instead.
		var validatePhase *queryPhase
		if env.profile != nil {
			_, validatePhase = startQueryPhase(env, "VALIDATE", "float ordering source types")
			defer validatePhase.finish(-1)
		}
		unlimited := plan.limit == nil
		allFloat64 := true
		for i, raw := range sourceRows {
			if i&63 == 0 {
				if err := checkCtx(env.ctx); err != nil {
					return nil, true, err
				}
			}
			if column >= len(raw) {
				allFloat64 = false
				break
			}
			if _, ok := raw[column].(float64); !ok {
				allFloat64 = false
				break
			}
		}
		validatePhase.finish(0)
		if allFloat64 {
			rs, err := executeSimpleSelectFloatOrderedTopN(env, plan, sourceRows, column, keepCount, unlimited || fullSort)
			return rs, true, err
		}
	}
	// A single stored column of one type (INT, TEXT, ...) sorts unboxed. Mixed,
	// NaN or unsupported values decline and reach the generic path below.
	if column, ok := simpleTypedOrderColumn(plan); ok {
		rs, handled, err := executeTypedOrderedSelect(env, plan, sourceRows, column, keepCount, out)
		if err != nil || handled {
			return rs, true, err
		}
	}
	// Several direct columns compare as encoded key bytes, equivalent to the
	// generic per-key comparison. Unsupported values decline to the generic path.
	if columns, ok := simpleTypedMultiOrderColumns(plan); ok {
		rs, handled, err := executeTypedMultiOrderedSelect(env, plan, sourceRows, columns, keepCount, out)
		if err != nil || handled {
			return rs, true, err
		}
	}
	return executeSimpleSelectRawOrder(env, plan, sourceRows, rowCount, keepCount, fullSort, out)
}

func projectOrderedIndexPage(env ExecEnv, plan *simpleSelectPlan, sourceRows [][]any, out *ColumnarResultSet) (*ResultSet, bool, error) {
	if err := checkCtx(env.ctx); err != nil {
		return nil, true, err
	}
	start := 0
	if plan.offset != nil {
		start = min(max(*plan.offset, 0), len(plan.rowIDs))
	}
	ids := plan.rowIDs[start:]
	var phase *queryPhase
	if env.profile != nil {
		_, phase = startQueryPhase(env, "PROJECT", "ordered index page")
		defer phase.finish(-1)
	}
	for i, id := range ids {
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		if id < 0 || id >= len(sourceRows) {
			return nil, true, fmt.Errorf("index %q returned invalid row id %d", plan.indexName, id)
		}
	}
	if out != nil {
		if p := env.driverPage; p != nil && out == &p.Columns {
			*out = p.project(plan.outputCols, len(ids))
		} else {
			*out = newColumnarResult(plan.outputCols, len(ids))
		}
		for _, id := range ids {
			if err := appendColumnarRow(plan, sourceRows[id], out); err != nil {
				return nil, true, err
			}
		}
		out.RowCount = len(ids)
		phase.finish(int64(len(ids)))
		return nil, true, nil
	}
	rows := make([]Row, 0, len(ids))
	for _, id := range ids {
		row, err := projectRawRow(plan, sourceRows[id])
		if err != nil {
			return nil, true, err
		}
		rows = append(rows, row)
	}
	phase.finish(int64(len(ids)))
	return &ResultSet{Cols: plan.outputCols, Rows: rows}, true, nil
}

// executeSimpleSelectRawOrder is the generic ordered path. It collects raw
// ordering keys, then keeps a bounded heap or sorts every candidate, and
// projects only the requested page.
func executeSimpleSelectRawOrder(env ExecEnv, plan *simpleSelectPlan, sourceRows [][]any, rowCount, keepCount int, fullSort bool, out *ColumnarResultSet) (*ResultSet, bool, error) {
	// Keep bindings local to this execution. Unsupported expressions (including
	// statement-clock calls) still evaluate against the execution's raw plan.
	// Direct columns and the specialized float scorers in the dispatcher need no callbacks.
	var orderValues []rawValueEvaluator
	if plan.orderCols == nil {
		orderValues = make([]rawValueEvaluator, len(plan.orderExprs))
		for i, expr := range plan.orderExprs {
			orderValues[i] = compileRawValue(plan.colIndex, expr)
		}
	}

	var scanPhase *queryPhase
	if env.profile != nil {
		detail := "collect raw ordering keys"
		operation := "SCAN/FILTER"
		if keepCount > 0 && !fullSort {
			detail = "retain bounded ordering candidates"
			operation = "SCAN/FILTER/TOP-N"
		}
		_, scanPhase = startQueryPhase(env, operation, detail)
		defer scanPhase.finish(-1)
	}

	// A bounded top-N query stores candidates in topRows. Do not also allocate
	// the full-sort slice: LIMIT queries are common in database/sql callers and
	// the duplicate initial backing array survived for the whole execution even
	// though no item was ever appended to it.
	var rows []orderedRawRow
	// keyArena backs the per-row keys slices of multi-column orders in a few
	// large chunks. Freshly packed keys sort measurably faster than reads
	// scattered across per-row allocations or the raw rows themselves, and
	// the chunks cost a handful of allocations instead of one per row.
	var keyArena, reusableKeys []any
	var topRows orderedRawRowHeap
	useTopN := keepCount > 0 && !fullSort
	if useTopN {
		if len(plan.orderBy) > 1 {
			keyArena = make([]any, 0, min(keepCount+1, rawKeyArenaChunkRows)*len(plan.orderBy))
		}
		topRows = orderedRawRowHeap{
			plan:  plan,
			items: make([]orderedRawRow, 0, simpleSelectInitialCap(plan)),
		}
	} else {
		capacity := simpleSelectInitialCap(plan)
		if fullSort {
			capacity = rowCount
		}
		rows = make([]orderedRawRow, 0, capacity)
	}
	// Validate the full key width even when the leading value alone
	// can reject a row. A short row must still report the missing column.
	requiredWidth := 0
	for _, col := range plan.orderCols {
		requiredWidth = max(requiredWidth, col+1)
	}
	for i := 0; i < rowCount; i++ {
		rowID := i
		if plan.rowIDs != nil {
			rowID = plan.rowIDs[i]
		}
		if rowID < 0 || rowID >= len(sourceRows) {
			return nil, true, fmt.Errorf("index %q returned invalid row id %d", plan.indexName, rowID)
		}
		raw := sourceRows[rowID]
		// Check context cancellation every 64 rows to reduce channel-select overhead.
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		var match bool
		var err error
		if plan.filter != nil {
			match, err = plan.filter(raw)
		} else {
			match, err = evalRawWhere(plan, raw)
		}
		if err != nil {
			return nil, true, err
		}
		if !match {
			continue
		}
		var item orderedRawRow
		switch {
		case plan.orderCols != nil:
			// Every ORDER BY term is a direct column reference: read sort
			// keys straight out of the raw row instead of the per-term
			// evalRawExpr map lookups.
			if len(raw) < requiredWidth {
				for k, col := range plan.orderCols {
					if col >= len(raw) {
						return nil, true, fmt.Errorf("column %q is out of range", plan.orderExprs[k].(*VarRef).Name)
					}
				}
			}
			if useTopN && len(plan.orderCols) > 1 && len(topRows.items) == keepCount {
				// Skip packing the remaining keys of a strictly worse row.
				// Ties still need the complete ordering and scan position.
				first := plan.orderBy[0]
				if compareOrderedValueNulls(topRows.items[0].keys[0], raw[plan.orderCols[0]], first.Desc, first.Nulls) < 0 {
					continue
				}
			}
			if len(plan.orderCols) == 1 {
				item = orderedRawRow{raw: raw, key: raw[plan.orderCols[0]]}
			} else {
				keys := reusableKeys
				if keys == nil {
					keyArena, keys = reserveKeySlots(keyArena, len(plan.orderCols))
				}
				for i, col := range plan.orderCols {
					keys[i] = raw[col]
				}
				item = orderedRawRow{raw: raw, keys: keys}
			}
		case len(plan.orderExprs) == 1:
			key, err := evalRawOrderKey(plan, raw, plan.orderExprs[0], orderValues[0])
			if err != nil {
				return nil, true, err
			}
			item = orderedRawRow{raw: raw, key: key}
		default:
			keys := reusableKeys
			if keys == nil {
				keyArena, keys = reserveKeySlots(keyArena, len(plan.orderExprs))
			}
			for i, expr := range plan.orderExprs {
				v, err := evalRawOrderKey(plan, raw, expr, orderValues[i])
				if err != nil {
					return nil, true, err
				}
				keys[i] = v
			}
			item = orderedRawRow{raw: raw, keys: keys}
		}
		item.idx = i
		if useTopN {
			reusableKeys = topRows.pushBounded(item, keepCount)
		} else {
			rows = append(rows, item)
		}
	}
	if useTopN {
		rows = topRows.items
	}

	scanPhase.finish(int64(len(rows)))
	var sortPhase *queryPhase
	if env.profile != nil {
		_, sortPhase = startQueryPhase(env, "SORT", "order raw candidates")
	}
	// Sort a permutation of positions instead of the items themselves: a swap
	// moves 4 bytes instead of a whole orderedRawRow, which is what dominates
	// large sorts. perm starts as the identity permutation, so its values are
	// pre-sort positions; breaking comparator ties on them makes the unstable
	// pdqsort preserve scan order, including after heap swaps, without
	// symMerge's O(n log² n) element moves.
	perm := make([]int32, len(rows))
	for i := range perm {
		perm[i] = int32(i)
	}
	if useTopN {
		// Keep the established bounded path, including for small pages;
		// full scans benefit from the generic sort's direct element swaps.
		sort.Sort(orderedRawRowsPermAsc{plan: plan, items: rows, perm: perm})
	} else {
		sortFullOrderedRawPositions(plan, rows, perm)
	}
	sortPhase.finish(int64(len(rows)))

	start := 0
	if plan.offset != nil && *plan.offset > 0 {
		start = *plan.offset
	}
	if start > len(perm) {
		return &ResultSet{Cols: plan.outputCols, Rows: []Row{}}, true, nil
	}
	perm = perm[start:]
	if plan.limit != nil && *plan.limit < len(perm) {
		perm = perm[:*plan.limit]
	}

	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "materialize ordered page")
		defer projectPhase.finish(-1)
	}
	if out != nil {
		*out = newColumnarResult(plan.outputCols, len(perm))
		for _, p := range perm {
			if err := appendColumnarRow(plan, rows[p].raw, out); err != nil {
				return nil, true, err
			}
		}
		out.RowCount = len(perm)
		projectPhase.finish(int64(out.RowCount))
		return nil, true, nil
	}
	outRows := make([]Row, 0, len(perm))
	for _, p := range perm {
		out, err := projectRawRow(plan, rows[p].raw)
		if err != nil {
			return nil, true, err
		}
		outRows = append(outRows, out)
	}
	projectPhase.finish(int64(len(outRows)))
	return &ResultSet{Cols: plan.outputCols, Rows: outRows}, true, nil
}

func evalRawOrderKey(plan *simpleSelectPlan, raw []any, expr Expr, value rawValueEvaluator) (any, error) {
	if value != nil {
		return value(raw)
	}
	return evalRawExpr(plan, raw, expr)
}

func sortFullOrderedRawPositions(plan *simpleSelectPlan, rows []orderedRawRow, perm []int32) {
	switch len(plan.orderBy) {
	case 1:
		desc := plan.orderBy[0].Desc
		nulls := plan.orderBy[0].Nulls
		slices.SortFunc(perm, func(i, j int32) int {
			a, b := &rows[i], &rows[j]
			if cmp := compareOrderedValueNulls(a.key, b.key, desc, nulls); cmp != 0 {
				return cmp
			}
			if a.idx < b.idx {
				return -1
			}
			if a.idx > b.idx {
				return 1
			}
			return 0
		})
	case 2:
		d0, n0 := plan.orderBy[0].Desc, plan.orderBy[0].Nulls
		d1, n1 := plan.orderBy[1].Desc, plan.orderBy[1].Nulls
		slices.SortFunc(perm, func(i, j int32) int {
			a, b := &rows[i], &rows[j]
			if cmp := compareOrderedValueNulls(a.keys[0], b.keys[0], d0, n0); cmp != 0 {
				return cmp
			}
			if cmp := compareOrderedValueNulls(a.keys[1], b.keys[1], d1, n1); cmp != 0 {
				return cmp
			}
			if a.idx < b.idx {
				return -1
			}
			if a.idx > b.idx {
				return 1
			}
			return 0
		})
	case 3:
		d0, n0 := plan.orderBy[0].Desc, plan.orderBy[0].Nulls
		d1, n1 := plan.orderBy[1].Desc, plan.orderBy[1].Nulls
		d2, n2 := plan.orderBy[2].Desc, plan.orderBy[2].Nulls
		slices.SortFunc(perm, func(i, j int32) int {
			a, b := &rows[i], &rows[j]
			if cmp := compareOrderedValueNulls(a.keys[0], b.keys[0], d0, n0); cmp != 0 {
				return cmp
			}
			if cmp := compareOrderedValueNulls(a.keys[1], b.keys[1], d1, n1); cmp != 0 {
				return cmp
			}
			if cmp := compareOrderedValueNulls(a.keys[2], b.keys[2], d2, n2); cmp != 0 {
				return cmp
			}
			if a.idx < b.idx {
				return -1
			}
			if a.idx > b.idx {
				return 1
			}
			return 0
		})
	default:
		slices.SortFunc(perm, func(i, j int32) int {
			return compareOrderedRawRows(plan, &rows[i], &rows[j])
		})
	}
}

// rawKeyArenaChunkRows sizes keyArena chunks in rows' worth of keys. Chunking
// keeps allocation proportional to matched rows — a selective WHERE must not
// pre-pay key storage for the whole table — while keeping each chunk's keys
// densely packed for the sort comparator.
const rawKeyArenaChunkRows = 4096

// reserveKeySlots carves a length-k keys slice out of arena, starting a fresh
// chunk when the current one is full. Full chunks stay referenced by the item
// key slices already pointing into them; the capped three-index views can
// never overlap.
func reserveKeySlots(arena []any, k int) (newArena, keys []any) {
	if len(arena)+k > cap(arena) {
		arena = make([]any, 0, rawKeyArenaChunkRows*k)
	}
	start := len(arena)
	arena = arena[: start+k : cap(arena)]
	return arena, arena[start : start+k : start+k]
}

// orderedRawRowsPermAsc sorts indices, breaking key ties by their original
// position so the bounded path retains its established stable ordering.
type orderedRawRowsPermAsc struct {
	plan  *simpleSelectPlan
	items []orderedRawRow
	perm  []int32
}

func (s orderedRawRowsPermAsc) Len() int { return len(s.perm) }
func (s orderedRawRowsPermAsc) Less(i, j int) bool {
	pi, pj := s.perm[i], s.perm[j]
	if cmp := compareOrderedRawRows(s.plan, &s.items[pi], &s.items[pj]); cmp != 0 {
		return cmp < 0
	}
	return pi < pj
}
func (s orderedRawRowsPermAsc) Swap(i, j int) { s.perm[i], s.perm[j] = s.perm[j], s.perm[i] }

type orderedRawRowHeap struct {
	plan  *simpleSelectPlan
	items []orderedRawRow
}

func (h orderedRawRowHeap) Len() int { return len(h.items) }

func (h orderedRawRowHeap) Less(i, j int) bool {
	return compareOrderedRawRows(h.plan, &h.items[i], &h.items[j]) > 0
}

func (h orderedRawRowHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
}

// orderedRawRowHeapPush and its Fix-path counterpart below replicate
// container/heap's up/down algorithm directly on the concrete type instead of
// going through heap.Interface — same rationale and pattern as
// orderedValueRowHeapPush above: heap.Push boxes each orderedRawRow into an
// `any`, costing one allocation per row while the top-N heap fills.
func orderedRawRowHeapPush(h *orderedRawRowHeap, v orderedRawRow) {
	h.items = append(h.items, v)
	orderedRawRowHeapUp(*h, len(h.items)-1)
}

func orderedRawRowHeapUp(h orderedRawRowHeap, j int) {
	for {
		i := (j - 1) / 2
		if i == j || !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		j = i
	}
}

func orderedRawRowHeapDown(h orderedRawRowHeap, i0 int) {
	n := h.Len()
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1
		if j2 := j1 + 1; j2 < n && h.Less(j2, j1) {
			j = j2
		}
		if !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		i = j
	}
}

// pushBounded returns keys no longer referenced by the heap. The caller may
// overwrite them for its next candidate, bounding key storage by LIMIT+OFFSET.
func (h *orderedRawRowHeap) pushBounded(item orderedRawRow, keepCount int) []any {
	if keepCount <= 0 {
		return item.keys
	}
	if len(h.items) == keepCount && compareOrderedRawRows(h.plan, &h.items[0], &item) <= 0 {
		return item.keys
	}
	return h.pushAccepted(item, keepCount)
}

// pushAccepted inserts a candidate already compared with the worst entry.
func (h *orderedRawRowHeap) pushAccepted(item orderedRawRow, keepCount int) []any {
	if len(h.items) < keepCount {
		orderedRawRowHeapPush(h, item)
		return nil
	}
	reusable := h.items[0].keys
	h.items[0] = item
	orderedRawRowHeapDown(*h, 0)
	return reusable
}

func compareOrderedRawRows(plan *simpleSelectPlan, a, b *orderedRawRow) int {
	if len(plan.orderBy) == 1 {
		if cmp := compareOrderedValueNulls(a.key, b.key, plan.orderBy[0].Desc, plan.orderBy[0].Nulls); cmp != 0 {
			return cmp
		}
	} else {
		for i, oi := range plan.orderBy {
			if cmp := compareOrderedValueNulls(a.keys[i], b.keys[i], oi.Desc, oi.Nulls); cmp != 0 {
				return cmp
			}
		}
	}
	if a.idx < b.idx {
		return -1
	}
	if a.idx > b.idx {
		return 1
	}
	return 0
}
