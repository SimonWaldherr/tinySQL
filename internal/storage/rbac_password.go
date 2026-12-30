//go:build !js || !wasm || !tinysql_minimal

package storage

import (
	"fmt"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
)

// CreateUser adds a new user with a bcrypt-hashed password. Returns an
// error if the name is already taken (case-insensitive) or the password is
// empty (an empty password would make Authenticate meaningless — bcrypt
// would happily hash "" too, but rejecting it here catches the mistake of
// e.g. an unpopulated config field at the source instead of silently
// creating a passwordless account).
func (c *CatalogManager) CreateUser(name, password string, roles []string) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("user name must not be empty")
	}
	if password == "" {
		return fmt.Errorf("user %q: password must not be empty", name)
	}
	key := strings.ToLower(name)
	c.lockRBACWrite()
	defer c.unlockRBACWrite()
	if _, exists := c.rbac.users[key]; exists {
		return fmt.Errorf("user %q already exists", name)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return fmt.Errorf("hash password: %w", err)
	}
	c.rbac.users[key] = &CatalogUser{
		Name:         name,
		PasswordHash: string(hash),
		Roles:        append([]string(nil), roles...),
		CreatedAt:    time.Now(),
	}
	return nil
}

// SetUserPassword replaces only the hash. A hashing failure must leave
// the account and its permissions intact.
func (c *CatalogManager) SetUserPassword(name, password string) error {
	if password == "" {
		return fmt.Errorf("user %q: password must not be empty", name)
	}
	c.lockRBACWrite()
	defer c.unlockRBACWrite()
	user, ok := c.rbac.users[strings.ToLower(name)]
	if !ok {
		return fmt.Errorf("user %q does not exist", name)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return fmt.Errorf("hash password: %w", err)
	}
	user.PasswordHash = string(hash)
	return nil
}

// Authenticate verifies a password against the stored bcrypt hash in
// constant time (bcrypt.CompareHashAndPassword is itself constant-time
// with respect to the password content). Returns false for an unknown or
// disabled user without distinguishing why, so a caller can't use timing
// or error content to enumerate valid usernames.
func (c *CatalogManager) Authenticate(name, password string) bool {
	key := strings.ToLower(name)
	c.rbac.mu.RLock()
	u, exists := c.rbac.users[key]
	var hash string
	if exists && !u.Disabled {
		hash = u.PasswordHash
	}
	c.rbac.mu.RUnlock()
	if hash == "" {
		// Still run bcrypt against a fixed dummy hash so a request for a
		// nonexistent user takes roughly the same time as a real one,
		// rather than returning instantly and leaking username validity
		// through a timing side channel.
		_ = bcrypt.CompareHashAndPassword([]byte(dummyBcryptHash), []byte(password))
		return false
	}
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}

// dummyBcryptHash is a valid bcrypt hash of an arbitrary fixed string, used
// purely to give Authenticate's "user not found" path the same bcrypt-cost
// timing profile as its "user found" path.
const dummyBcryptHash = "$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy"
