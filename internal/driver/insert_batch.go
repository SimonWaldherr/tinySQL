package driver

import (
	"context"
	"database/sql"
	"errors"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// TryInsertBatch coalesces simple positional imports on the pinned native
// connection. A declined batch leaves the table unchanged for normal binding.
func TryInsertBatch(pinned *sql.Conn, query string, count int, argsAt func(int) []any) (bool, error) {
	if count < 2 {
		return false, nil
	}
	if _, named, err := rewriteNamedParameters(query); err != nil || named != nil {
		return false, nil
	}
	pq, _ := execPreparedFor(query)
	if pq == nil || pq.argOrder != nil {
		return false, nil
	}
	exec, err := pq.acquire()
	if err != nil {
		return false, nil
	}
	defer exec.release()
	s, ok := exec.statement.(*engine.Insert)
	if !ok || s.Cached || s.Select != nil || s.DefaultValues || s.OnConflict != nil ||
		s.OnConflictDoNothing || len(s.Returning) != 0 || len(s.Rows) != 1 || len(s.Rows[0]) != pq.inputCount {
		return false, nil
	}
	for i, expr := range s.Rows[0] {
		if expr != exec.params[i] {
			return false, nil
		}
	}
	used := false
	err = pinned.Raw(func(raw any) error {
		c, ok := raw.(*conn)
		if !ok || !c.srv.embeddedDB || c.srv.db.StorageMode() != storage.ModeMemory || c.srv.db.IsReadOnly() || c.txReadOnly {
			return nil
		}
		insert := engine.NewBatchInsert(s.Table, s.Cols, count, pq.inputCount, argsAt)
		_, err := c.executeWriteStatement(context.Background(), insert)
		if errors.Is(err, engine.ErrBatchUnsupported) {
			return nil
		}
		used = true
		return err
	})
	return used, err
}
