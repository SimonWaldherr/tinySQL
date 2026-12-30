//go:build !js || !wasm || !tinysql_minimal

package tinysql

import "golang.org/x/crypto/argon2"

// DeriveKeyFromPassphrase derives an AES-256 key from a human-chosen
// passphrase using Argon2id (memory-hard, resists large-scale offline
// guessing better than a plain PBKDF2/SHA hash). salt must be a fixed,
// persisted value (see NewEncryptionSalt) — the same passphrase and salt
// always derive the same key, but a different salt derives a different
// key from the same passphrase.
//
// Example:
//
//	salt, _ := tinysql.NewEncryptionSalt()   // generate once, persist it yourself
//	key := tinysql.DeriveKeyFromPassphrase("correct horse battery staple", salt)
//	db, err := tinysql.OpenDB(tinysql.StorageConfig{
//	    Mode: tinysql.ModeDisk, Path: "./data", EncryptionKey: key,
//	})
func DeriveKeyFromPassphrase(passphrase string, salt []byte) []byte {
	// Keep the cost parameters stable so existing databases remain readable.
	return argon2.IDKey([]byte(passphrase), salt, 1, 64*1024, 4, EncryptionKeySize)
}
