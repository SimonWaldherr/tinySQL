package storage

import (
	"fmt"
	"testing"
)

func BenchmarkCatalogObjectCopy(b *testing.B) {
	c := NewCatalogManager()
	for i := range 1024 {
		name := fmt.Sprintf("table_%04d", i)
		c.tables[name] = &CatalogTable{Schema: "public", Name: name}
	}
	b.ReportAllocs()
	for b.Loop() {
		snapshot := catalogToDisk(c)
		if len(snapshot.Tables) != 1024 || snapshot.Tables[0].Name != "table_0000" {
			b.Fatal("invalid catalog")
		}
	}
}

func TestCatalogObjectCopy(t *testing.T) {
	c := NewCatalogManager()
	c.tables["b"] = &CatalogTable{Schema: "z", Name: "b"}
	c.tables["a"] = &CatalogTable{Schema: "z", Name: "a"}
	c.tables["c"] = &CatalogTable{Schema: "a", Name: "c"}
	c.indexes["idx"] = &CatalogIndex{Columns: []string{"id"}}
	c.funcs["fn"] = &CatalogFunction{ArgTypes: []string{"int"}}
	snapshot := catalogToDisk(c)
	snapshot.Indexes[0].Columns[0] = "changed"
	snapshot.Funcs[0].ArgTypes[0] = "changed"
	if c.indexes["idx"].Columns[0] != "id" || c.funcs["fn"].ArgTypes[0] != "int" {
		t.Fatal("nested fields alias live catalog")
	}
	for i, want := range []string{"c", "a", "b"} {
		if snapshot.Tables[i].Name != want {
			t.Fatalf("position %d: want %s", i, want)
		}
		snapshot.Tables[i].Name = "changed"
		if c.tables[want].Name != want {
			t.Fatal("snapshot aliased catalog")
		}
	}
}
