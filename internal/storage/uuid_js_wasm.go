package storage

import (
	"encoding/gob"
	"fmt"
	"strings"
	"uuid"
)

// UUID uses Go's UUID implementation and the native snapshot wire format.
// A plain standard-library UUID would be encoded by gob as an array.
type UUID uuid.UUID

func init() { gob.RegisterName("github.com/google/uuid.UUID", UUID{}) }

func ParseUUID(s string) (UUID, error) {
	const prefix = "urn:uuid:"
	if len(s) == len(prefix)+36 && strings.EqualFold(s[:len(prefix)], prefix) {
		s = s[len(prefix):]
	}
	u, err := uuid.Parse(s)
	return UUID(u), err
}

func NewUUIDString() string                 { return uuid.NewV4().String() }
func (u UUID) String() string               { return uuid.UUID(u).String() }
func (u UUID) MarshalText() ([]byte, error) { return uuid.UUID(u).MarshalText() }
func (u *UUID) UnmarshalText(text []byte) error {
	id, err := ParseUUID(string(text))
	if err == nil {
		*u = id
	}
	return err
}

func (u UUID) MarshalBinary() ([]byte, error) { return u[:], nil }

func (u *UUID) UnmarshalBinary(data []byte) error {
	if len(data) != len(u) {
		return fmt.Errorf("invalid UUID (got %d bytes)", len(data))
	}
	copy(u[:], data)
	return nil
}
