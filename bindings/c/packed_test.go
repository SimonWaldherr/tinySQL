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
