//go:build !js || !wasm

package storage

import "github.com/google/uuid"

// UUID preserves the concrete type used by native importers and snapshots.
type UUID = uuid.UUID

func init() { safeGobRegister(UUID{}) }

func ParseUUID(s string) (UUID, error) { return uuid.Parse(s) }

func NewUUIDString() string { return uuid.NewString() }
