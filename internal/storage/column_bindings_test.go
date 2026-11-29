package storage

import "testing"

func TestColumnBindingsAcrossSchemaCopies(t *testing.T) {
	source := NewTable("Items", []Column{{Name: "Location", Type: TextType}}, false)
	source.ColumnBindings()
	clone := cloneTableForSharedTx(source)
	if source.columnBindings.Load() != clone.columnBindings.Load() {
		t.Fatal("cloned table lost its column bindings")
	}
	if err := clone.RenameColumn("location", "Region"); err != nil {
		t.Fatal(err)
	}
	bindings := clone.ColumnBindings()
	if idx, ok := bindings["items.region"]; !ok || idx != 0 {
		t.Fatalf("qualified binding for renamed column: %v", bindings)
	}
	if _, ok := bindings["items.location"]; ok {
		t.Fatalf("old binding survived a rename: %v", bindings)
	}
	if _, ok := source.ColumnBindings()["items.location"]; !ok {
		t.Fatal("renaming a column in the clone changed its source")
	}
	source.Cols = append(source.Cols, Column{Name: "Name", Type: TextType})
	if idx, ok := source.ColumnBindings()["name"]; !ok || idx != 1 {
		t.Fatal("column binding missed a directly appended column")
	}
}
