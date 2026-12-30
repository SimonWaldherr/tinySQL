//go:build !js || !wasm || !tinysql_minimal

package tinysql

import (
	"bytes"
	"testing"
)

func TestDeriveKeyFromPassphraseDeterministic(t *testing.T) {
	salt, err := NewEncryptionSalt()
	if err != nil {
		t.Fatalf("NewEncryptionSalt: %v", err)
	}
	k1 := DeriveKeyFromPassphrase("correct horse battery staple", salt)
	k2 := DeriveKeyFromPassphrase("correct horse battery staple", salt)
	if !bytes.Equal(k1, k2) {
		t.Error("expected the same passphrase+salt to derive the same key")
	}
	if len(k1) != EncryptionKeySize {
		t.Errorf("expected a %d-byte key, got %d", EncryptionKeySize, len(k1))
	}

	k3 := DeriveKeyFromPassphrase("a different passphrase", salt)
	if bytes.Equal(k1, k3) {
		t.Error("expected a different passphrase to derive a different key")
	}

	salt2, _ := NewEncryptionSalt()
	k4 := DeriveKeyFromPassphrase("correct horse battery staple", salt2)
	if bytes.Equal(k1, k4) {
		t.Error("expected a different salt to derive a different key from the same passphrase")
	}
}
