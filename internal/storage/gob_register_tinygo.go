//go:build tinygo.wasm || baremetal

package storage

import (
	"math/big"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
	"github.com/google/uuid"
)

func init() {
	// TinyGo's gob implementation treats pointer and value registrations for
	// the same concrete type as conflicting names. Register the concrete value
	// forms used by tinySQL snapshots exactly once.
	safeGobRegister(bson.Value{})
	safeGobRegister(diskTable{})
	safeGobRegister(Table{})
	safeGobRegister([]float64{})
	safeGobRegister([]byte{})
	safeGobRegister([]any{})
	safeGobRegister(time.Time{})
	safeGobRegister(map[string]any{})
	safeGobRegister(big.Rat{})
	safeGobRegister(uuid.UUID{})
}
