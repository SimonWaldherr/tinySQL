//go:build tinysql_minimal

package storage

import "testing"

func TestMinimalWASMPasswordUnavailable(t *testing.T) {
	c := NewCatalogManager()
	if err := c.CreateUser("new", "test", nil); err != errPasswordUnavailable || c.HasUsers() {
		t.Fatalf("create: %v", err)
	}
	c.rbac.users["existing"] = &CatalogUser{Name: "existing", PasswordHash: "unchanged"}
	if err := c.SetUserPassword("existing", "test"); err != errPasswordUnavailable || c.rbac.users["existing"].PasswordHash != "unchanged" {
		t.Fatalf("change: %v", err)
	}
	if !c.IsRBACEnabled() || c.Authenticate("existing", "test") || c.Authenticate("unknown", "test") {
		t.Fatal("minimal profile must reject password authentication and retain access checks")
	}
}
