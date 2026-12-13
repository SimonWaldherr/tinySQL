package engine

import "strings"

// CREATE TABLE AS, INSERT SELECT and CTE column lists consume SELECT values by position.
// Keep the executor's native representation until the destination is built.
type materializedSelect struct {
	names  []string
	count  int
	values [][]any
	rows   []Row
	keys   []string
}

func (m *materializedSelect) value(row, col int) any {
	if m.values != nil {
		return m.values[col][row]
	}
	return m.rows[row][m.keys[col]]
}

func materializeSelect(env ExecEnv, s *Select) (materializedSelect, error) {
	var columns ColumnarResultSet
	var rs *ResultSet
	var err error
	// A sibling CTE may shadow a stored table of the same name. Only
	// the full SELECT dispatcher resolves those bindings and outer scopes.
	handled := false
	if env.applyOuter == nil && env.profile == nil && !selectReferencesCTE(env, s) && directInsertProjections(s.Projs) {
		handled, err = executeSimpleColumnarSelect(env, s, &columns)
	}
	if !handled && err == nil {
		rs, err = execStmtWithColumns(env, s, &columns)
	}
	if err != nil {
		return materializedSelect{}, err
	}
	if rs == nil {
		return materializedSelect{names: columns.Cols, count: columns.RowCount, values: columns.Values}, nil
	}
	return materializedRows(rs), nil
}

func materializedRows(rs *ResultSet) materializedSelect {
	keys := make([]string, len(rs.Cols))
	for i, name := range rs.Cols {
		keys[i] = strings.ToLower(name)
	}
	return materializedSelect{names: rs.Cols, count: len(rs.Rows), rows: rs.Rows, keys: keys}
}
