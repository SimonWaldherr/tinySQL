package storage

import "strings"

// TxBase records table versions as of BEGIN. A single table fits inline.
// Larger shared snapshots keep a name directory pointing to pinned tables
// and freeze a version only when the shadow releases that table's pin.
type TxBase struct {
	oneRef         TableRef
	one            txTableVersion
	tables         map[string]map[string]*Table
	versions       map[TableRef]txTableVersion
	tableCount     int
	stableIdentity bool // backend reloads can assign a new in-memory incarnation
}

type txTableVersion struct {
	name        string
	version     int
	incarnation uint64
}

func versionOfTable(table *Table) txTableVersion {
	return txTableVersion{name: table.Name, version: table.Version, incarnation: table.incarnation}
}

func (b *TxBase) recordVersion(tenant, key string, table *Table) {
	ref := TableRef{Tenant: tenant, Table: key}
	version := versionOfTable(table)
	if b.tableCount == 1 {
		b.oneRef, b.one = ref, version
		return
	}
	if b.versions == nil {
		b.versions = make(map[TableRef]txTableVersion)
	}
	b.versions[ref] = version
}

func (b *TxBase) freezeBeforeUnpin(tenant, key string, table *Table) {
	if b == nil {
		return
	}
	tenant = strings.ToLower(tenant)
	if b.tables[tenant][key] == table {
		ref := TableRef{Tenant: tenant, Table: key}
		if _, frozen := b.versions[ref]; !frozen {
			b.recordVersion(tenant, key, table)
		}
	}
}

func (b *TxBase) lookup(ref TableRef) (txTableVersion, bool) {
	if b.tableCount <= 1 {
		return b.one, b.tableCount == 1 && ref == b.oneRef
	}
	if v, found := b.versions[ref]; found {
		return v, true
	}
	if table := b.tables[ref.Tenant][ref.Table]; table != nil {
		return versionOfTable(table), true
	}
	return txTableVersion{}, false
}

func (v txTableVersion) replacedBy(t *Table) bool {
	return v.incarnation != 0 && t.incarnation != 0 && v.incarnation != t.incarnation
}

// Matches reports whether the live table still has its BEGIN identity and
// version. A nil current table means that the name is absent.
func (b *TxBase) Matches(tenant, name string, current *Table) bool {
	v, found := b.lookup(TableRef{Tenant: strings.ToLower(tenant), Table: canonicalTableName(name)})
	if !found || current == nil {
		return !found && current == nil
	}
	return v.version == current.Version && (!b.stableIdentity || !v.replacedBy(current))
}

// Changes compares the transaction's final shadow with its BEGIN versions.
// The caller must hold the content lock protecting the shadow's tables.
func (b *TxBase) Changes(shadow *DB) []WALChange {
	var changes []WALChange
	total := 0
	mayHaveDrops := false
	for tenant, td := range shadow.tenants {
		total += len(td.tables)
		shared := b.tables[tenant]
		for key, table := range td.tables {
			if shared[key] == table {
				continue
			}
			before, found := b.lookup(TableRef{Tenant: tenant, Table: key})
			if !found {
				mayHaveDrops = true
			}
			recreated := found && before.replacedBy(table)
			if !found || before.version != table.Version || recreated {
				changes = append(changes, WALChange{Tenant: tenant, Name: table.Name, Table: table, recreated: recreated})
			}
		}
	}
	if mayHaveDrops || total < b.tableCount {
		addDrop := func(ref TableRef, name string) {
			td := shadow.tenants[ref.Tenant]
			if td == nil || td.tables[ref.Table] == nil {
				changes = append(changes, WALChange{Tenant: ref.Tenant, Name: name, Drop: true})
			}
		}
		switch {
		case b.tableCount == 1:
			addDrop(b.oneRef, b.one.name)
		case b.tables != nil:
			for tenant, tables := range b.tables {
				for key, table := range tables {
					// Use frozen metadata if this table was unpinned.
					ref := TableRef{Tenant: tenant, Table: key}
					if v, ok := b.versions[ref]; ok {
						addDrop(ref, v.name)
					} else {
						addDrop(ref, table.Name)
					}
				}
			}
		default:
			for ref, version := range b.versions {
				addDrop(ref, version.name)
			}
		}
	}
	sortWALChanges(changes)
	return changes
}
