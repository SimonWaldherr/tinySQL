//go:build !js || !wasm || !tinysql_minimal

package storage

import (
	"strings"
	"testing"
)

func TestPasswordChangePreservesAccount(t *testing.T) {
	c := NewCatalogManager()
	if err := c.CreateUser("Analyst", "first", []string{"readers"}); err != nil {
		t.Fatal(err)
	}
	if err := c.SetUserDisabled("Analyst", true); err != nil {
		t.Fatal(err)
	}
	before, _ := c.GetUser("Analyst")
	if err := c.SetUserPassword("analyst", strings.Repeat("x", 73)); err == nil {
		t.Fatal("bcrypt accepted an overlong password")
	}
	if err := c.SetUserPassword("analyst", "second"); err != nil {
		t.Fatal(err)
	}
	after, ok := c.GetUser("Analyst")
	if !ok || !after.Disabled || after.Name != before.Name || !after.CreatedAt.Equal(before.CreatedAt) || len(after.Roles) != 1 || after.Roles[0] != "readers" {
		t.Fatalf("account changed: %+v", after)
	}
	if c.Authenticate("Analyst", "second") {
		t.Fatal("disabled user authenticated")
	}
	if err := c.SetUserDisabled("Analyst", false); err != nil {
		t.Fatal(err)
	}
	if c.Authenticate("Analyst", "first") || !c.Authenticate("Analyst", "second") {
		t.Fatal("password change did not take effect")
	}
}
