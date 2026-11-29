package storage

import (
	"sync"
	"testing"
	"time"
)

func beginCatalogFixture(t *testing.T) *DB {
	t.Helper()
	db := NewDB()
	t.Cleanup(func() { _ = db.Close() })
	catalog := db.Catalog()
	for _, err := range []error{
		catalog.RegisterTable("main", "items", []Column{{Name: "id", Type: IntType}, {Name: "value", Type: TextType}}),
		catalog.RegisterView("main", "initial_view", "SELECT id FROM items"),
		catalog.RegisterIndexForTenant("default", &CatalogIndex{Schema: "main", Name: "items_key", Table: "items", Columns: []string{"id"}}),
		catalog.CreateRole("reader"),
		catalog.CreateRole("writer"),
		catalog.GrantPermission("reader", PermSelect, "main", "items"),
		catalog.GrantPermission("reader", PermUpdate, "main", "items"),
		catalog.CreateUser("alice", "catalog-test-password", []string{"reader"}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func TestBeginCatalogSnapshotTransactionIsolation(t *testing.T) {
	for _, constructor := range []struct {
		name string
		make func(*DB) (*DB, func())
	}{
		{"read", func(db *DB) (*DB, func()) { return db.SnapshotForReadTx(), func() {} }},
		{"write", func(db *DB) (*DB, func()) { return db.SnapshotForWriteTx(), func() {} }},
		{"pair", func(db *DB) (*DB, func()) { _, shadow := db.SnapshotForTx(); return shadow, func() {} }},
		{"shared-read", func(db *DB) (*DB, func()) { return db.SnapshotForReadTxShared() }},
		{"shared-pair", func(db *DB) (*DB, func()) { _, shadow, release := db.SnapshotForTxShared(); return shadow, release }},
	} {
		t.Run(constructor.name, func(t *testing.T) {
			db := beginCatalogFixture(t)
			before := db.SnapshotCatalog()
			db.LockContentForRead()
			shadow, release := constructor.make(db)
			db.UnlockContentForRead()
			t.Cleanup(release)
			if !shadow.IsShadow() || shadow.beginCatalog.Load() == nil || !shadow.BeginCatalogSnapshot().Equal(before) {
				t.Fatal("transaction snapshot did not retain its BEGIN catalog")
			}
			catalog := shadow.Catalog()
			for _, err := range []error{
				catalog.RegisterView("main", "private_view", "SELECT value FROM items"),
				catalog.RegisterIndexForTenant("default", &CatalogIndex{Schema: "main", Name: "items_key", Table: "items", Columns: []string{"value"}}),
				catalog.RevokePermission("reader", PermSelect, "main", "items"),
				catalog.GrantPermission("reader", PermDelete, "main", "items"),
				catalog.GrantRoleToUser("alice", "writer"),
			} {
				if err != nil {
					t.Fatal(err)
				}
			}
			if !db.SnapshotCatalog().Equal(before) || !shadow.BeginCatalogSnapshot().Equal(before) {
				t.Fatal("shadow DDL/index/RBAC changes mutated the live or BEGIN catalog")
			}
			afterShadow := shadow.SnapshotCatalog()
			if afterShadow.Equal(before) {
				t.Fatal("shadow catalog mutations were not visible in its current snapshot")
			}
			if err := db.Catalog().RegisterView("main", "live_view", "SELECT 2"); err != nil {
				t.Fatal(err)
			}
			if !shadow.SnapshotCatalog().Equal(afterShadow) || !shadow.BeginCatalogSnapshot().Equal(before) {
				t.Fatal("live DDL changed the transaction snapshot")
			}
		})
	}
}

func TestBeginCatalogSnapshotCurrentOutsideTransaction(t *testing.T) {
	for _, clone := range []bool{false, true} {
		db := beginCatalogFixture(t)
		if clone {
			db = db.DeepClone()
		}
		if db.beginCatalog.Load() != nil {
			t.Fatal("ordinary database/deep clone retained a BEGIN image")
		}
		before := db.BeginCatalogSnapshot()
		if err := db.Catalog().RegisterView("main", "later_view", "SELECT 2"); err != nil {
			t.Fatal(err)
		}
		after := db.BeginCatalogSnapshot()
		if after.Equal(before) || !after.Equal(db.SnapshotCatalog()) {
			t.Fatal("ordinary database/deep clone returned an obsolete catalog")
		}
	}
	var nilDB *DB
	if !nilDB.BeginCatalogSnapshot().Equal(nilDB.SnapshotCatalog()) {
		t.Fatal("nil database snapshot changed")
	}
}

func TestBeginCatalogSnapshotPromotionReleasesImage(t *testing.T) {
	db := beginCatalogFixture(t)
	shadow := db.SnapshotForWriteTx()
	before := shadow.BeginCatalogSnapshot()
	if err := shadow.Catalog().RegisterView("main", "committed_view", "SELECT 3"); err != nil {
		t.Fatal(err)
	}
	current := shadow.SnapshotCatalog()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			<-start
			for range 20 {
				got := shadow.BeginCatalogSnapshot()
				if !got.Equal(before) && !got.Equal(current) {
					t.Error("promotion exposed an unrelated catalog snapshot")
				}
			}
		})
	}
	close(start)
	shadow.PromoteShadow()
	wg.Wait()
	if shadow.IsShadow() || shadow.beginCatalog.Load() != nil || !shadow.BeginCatalogSnapshot().Equal(current) {
		t.Fatal("promotion retained the BEGIN image or returned its old contents")
	}
	if err := shadow.Catalog().RegisterView("main", "post_commit_view", "SELECT 4"); err != nil {
		t.Fatal(err)
	}
	if !shadow.BeginCatalogSnapshot().Equal(shadow.SnapshotCatalog()) || shadow.BeginCatalogSnapshot().Equal(current) {
		t.Fatal("promoted database did not snapshot its latest catalog")
	}
}

func TestBeginCatalogSharedSchemaHasPrivateWritersAndResults(t *testing.T) {
	db := NewDB()
	t.Cleanup(func() { _ = db.Close() })
	live := db.Catalog()
	if err := live.RegisterTable("main", "items", []Column{
		{Name: "id", Type: IntType, HasDefault: true, DefaultValue: 7},
	}); err != nil {
		t.Fatal(err)
	}
	if err := live.RegisterMaterializedView(&CatalogMaterializedView{Schema: "main", Name: "counts"}); err != nil {
		t.Fatal(err)
	}
	if err := live.RegisterView("main", "saved", "SELECT id FROM items"); err != nil {
		t.Fatal(err)
	}
	live.SetDependencies("main", "saved", "VIEW", []CatalogDependency{{DependsOnName: "items"}})
	first := db.SnapshotForWriteTx()
	second := db.SnapshotForWriteTx()
	one, two := first.Catalog(), second.Catalog()
	if !one.schemaShared || !two.schemaShared || one.tables["main.counts"] != two.tables["main.counts"] {
		t.Fatal("snapshots did not share BEGIN metadata")
	}

	for _, table := range one.GetTables() {
		table.Name = "caller copy"
	}
	for _, view := range one.GetViews() {
		view.SQLText = "SELECT 'caller copy'"
	}
	deps := one.GetDependencies()
	deps[0].DependsOnName = "caller copy"
	cols := one.GetColumns("main", "items")
	cols[0].Name = "caller copy"
	*cols[0].DefaultValue = "changed"
	all := one.GetAllColumns()
	*all[0].DefaultValue = "changed twice"
	if !first.SnapshotCatalog().Equal(first.BeginCatalogSnapshot()) {
		t.Fatal("editing returned metadata changed the catalog")
	}
	if err := one.FinishMaterializedViewRefresh("main", "counts", time.Now(), 1, 42, ""); err != nil {
		t.Fatal(err)
	}
	if err := one.RegisterTable("main", "items", []Column{{Name: "id", Type: TextType}}); err != nil {
		t.Fatal(err)
	}
	if err := one.DeleteView("main", "saved"); err != nil {
		t.Fatal(err)
	}
	one.SetDependencies("main", "counts", "MATERIALIZED VIEW", []CatalogDependency{{DependsOnName: "items"}})
	if got := one.tables["main.counts"].RowCount; got != 42 {
		t.Fatalf("refreshed row count = %d", got)
	}
	if !second.SnapshotCatalog().Equal(first.BeginCatalogSnapshot()) || !db.SnapshotCatalog().Equal(first.BeginCatalogSnapshot()) {
		t.Fatal("refresh or DDL changed sibling or live metadata")
	}
}
