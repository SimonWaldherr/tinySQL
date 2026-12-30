//go:build tinysql_minimal

package storage

import "errors"

var errPasswordUnavailable = errors.New("password authentication is unavailable in tinysql_minimal WASM builds, use WASM_PROFILE=full")

// Never accept a credential or change the catalog without the bcrypt backend.
func (*CatalogManager) CreateUser(string, string, []string) error { return errPasswordUnavailable }
func (*CatalogManager) SetUserPassword(string, string) error      { return errPasswordUnavailable }
func (*CatalogManager) Authenticate(string, string) bool          { return false }
