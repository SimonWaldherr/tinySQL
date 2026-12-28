//go:build cgo

package main

import (
	"encoding/binary"
	"math"
	"strings"
	"testing"
)

func TestPackedBatch(t *testing.T) {
	id := testDatabase(t)
	if _, err := executeScript(id, "CREATE TABLE v (id INT PRIMARY KEY, vec BLOB)"); err != nil {
		t.Fatal(err)
	}
	const insert = "INSERT INTO v VALUES (?, ?)"
	vec := func(key int64, x, y float32) []byte {
		data := binary.LittleEndian.AppendUint64(nil, uint64(key))
		data = binary.LittleEndian.AppendUint32(data, math.Float32bits(x))
		return binary.LittleEndian.AppendUint32(data, math.Float32bits(y))
	}
	if _, err := runSQL(id, "BEGIN", "", modeExec); err != nil {
		t.Fatal(err)
	}
	for _, data := range [][]byte{
		{0},
		append(vec(1, 1, 0), vec(2, 0, float32(math.NaN()))...),
		append(vec(1, 1, 0), vec(2, float32(math.Inf(-1)), 0)...),
	} {
		if result, err := executePacked(id, insert, data, 2); err == nil || !result.InTransaction {
			t.Fatalf("malformed batch: %+v, %v", result, err)
		}
	}
	// A malformed last record must leave earlier rows unapplied.
	data := append(vec(1, 1, 0), vec(2, 0, 1)...)
	if result, err := executePacked(id, insert, data, 2); err != nil || result.RowsAffected != 2 || result.Statements != 2 {
		t.Fatalf("valid batch: %+v, %v", result, err)
	}
	clear(data)
	rows, err := runSQL(id, "SELECT id,vec FROM v ORDER BY id", "", modeQuery)
	if err != nil || len(rows.Rows) != 2 || string(rows.Rows[0][1].([]byte)) != string(vec(1, 1, 0)[8:]) || string(rows.Rows[1][1].([]byte)) != string(vec(2, 0, 1)[8:]) {
		t.Fatalf("borrowed input retained: %+v, %v", rows, err)
	}
	if got, err := executePacked(id, insert, append(vec(3, 1, 0), vec(1, 1, 0)...), 2); err == nil || !strings.Contains(err.Error(), "row 1:") || !got.InTransaction {
		t.Fatalf("constraint violation: %+v, %v", got, err)
	}
	if _, err := runSQL(id, "ROLLBACK", "", modeExec); err != nil {
		t.Fatal(err)
	}
	if rows, err := runSQL(id, "SELECT id FROM v", "", modeQuery); err != nil || len(rows.Rows) != 0 {
		t.Fatalf("rollback: %+v, %v", rows, err)
	}
}

func TestPackedPoints(t *testing.T) {
	id := testDatabase(t)
	if _, err := executeScript(id, "CREATE TABLE p (id INT, x FLOAT, y FLOAT)"); err != nil {
		t.Fatal(err)
	}
	const insert = "INSERT INTO p VALUES (?, ?, ?)"
	point := binary.LittleEndian.AppendUint64(nil, 1<<63)
	point = binary.LittleEndian.AppendUint64(point, math.Float64bits(-1.5))
	point = binary.LittleEndian.AppendUint64(point, math.Float64bits(2.25))
	if result, err := executePacked(id, insert, nil, 0); err != nil || result.Statements != 0 {
		t.Fatal(result, err)
	}
	if _, err := executePacked(id, insert, point, 0); err != nil {
		t.Fatal(err)
	}
	for _, off := range []int{8, 16} {
		bad := append([]byte(nil), point...)
		binary.LittleEndian.PutUint64(bad[off:], math.Float64bits(math.Inf(1)))
		if _, err := executePacked(id, insert, append(point, bad...), 0); err == nil {
			t.Fatal("accepted infinite coordinate")
		}
	}
	rows, err := runSQL(id, "SELECT * FROM p", "", modeQuery)
	if err != nil || len(rows.Rows) != 1 || rows.Rows[0][0] != int64(math.MinInt64) || rows.Rows[0][1] != -1.5 || rows.Rows[0][2] != 2.25 {
		t.Fatalf("point: %+v, %v", rows, err)
	}
}

func TestPackedBatchOwnsRowsAndRespectsSavepoints(t *testing.T) {
	id := testDatabase(t)
	exec := func(query string) {
		t.Helper()
		if _, err := runSQL(id, query, "", modeExec); err != nil {
			t.Fatal(query, err)
		}
	}
	exec("CREATE TABLE v (id INT, vec BLOB)")
	exec("BEGIN")
	const insert = "INSERT INTO v (id, vec) VALUES (?, ?)"
	var data []byte
	for i := range 130 {
		data = binary.LittleEndian.AppendUint64(data, uint64(i))
		data = binary.LittleEndian.AppendUint32(data, math.Float32bits(float32(i)))
	}
	appendBlock := func() {
		t.Helper()
		r, err := executePacked(id, insert, data, 1)
		if err != nil || !r.InTransaction || r.RowsAffected != 130 || r.Statements != 130 {
			t.Fatalf("batch: %+v, %v", r, err)
		}
	}
	appendBlock()
	exec("SAVEPOINT loaded")
	appendBlock()
	clear(data)
	exec("ROLLBACK TO loaded")
	rows, err := runSQL(id, "SELECT id,vec FROM v ORDER BY id", "", modeQuery)
	if err != nil || len(rows.Rows) != 130 {
		t.Fatalf("after rollback to savepoint: %d rows, %v", len(rows.Rows), err)
	}
	for i, row := range rows.Rows {
		if row[0] != int64(i) || binary.LittleEndian.Uint32(row[1].([]byte)) != math.Float32bits(float32(i)) {
			t.Fatalf("row %d: %v", i, row)
		}
	}
	exec("ROLLBACK")
	if r, err := runSQL(id, "SELECT id FROM v", "", modeQuery); err != nil || len(r.Rows) != 0 {
		t.Fatalf("rollback: %+v, %v", r, err)
	}
}

func TestPackedBatchSchemaAndColumnOrder(t *testing.T) {
	id := testDatabase(t)
	const insert = "INSERT INTO p VALUES (?, ?, ?)"
	var data []byte
	for i := range 2 {
		data = binary.LittleEndian.AppendUint64(data, uint64(i))
		data = binary.LittleEndian.AppendUint64(data, math.Float64bits(1.25))
		data = binary.LittleEndian.AppendUint64(data, math.Float64bits(-3.5))
	}
	if _, err := executeScript(id, "CREATE TABLE p (id INT, x FLOAT, y FLOAT)"); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{insert, "INSERT INTO p (id,y,x) VALUES (?, ?, ?)"} {
		if r, err := executePacked(id, query, data, 0); err != nil || r.RowsAffected != 2 {
			t.Fatalf("%s: %+v, %v", query, r, err)
		}
	}
	r, err := runSQL(id, "SELECT x,y FROM p WHERE id=1 ORDER BY x", "", modeQuery)
	if err != nil || len(r.Rows) != 2 || r.Rows[0][0] != -3.5 || r.Rows[0][1] != 1.25 || r.Rows[1][0] != 1.25 || r.Rows[1][1] != -3.5 {
		t.Fatalf("column order: %+v, %v", r, err)
	}
	// Reuse exactly the cached SQL text against a different schema.
	if _, err := executeScript(id, "DROP TABLE p; CREATE TABLE p (id INT CHECK (id < 1), x FLOAT, y FLOAT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := executePacked(id, insert, data, 0); err == nil || !strings.Contains(err.Error(), "row 1:") {
		t.Fatalf("CHECK: %v", err)
	}
	if r, err := runSQL(id, "SELECT id FROM p", "", modeQuery); err != nil || len(r.Rows) != 1 || r.Rows[0][0] != int64(0) {
		t.Fatalf("earlier row lost: %+v, %v", r, err)
	}
}
