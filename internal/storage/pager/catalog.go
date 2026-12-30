package pager

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// ───────────────────────────────────────────────────────────────────────────
// System catalog — maps tenant/table names to B+Tree root pages
// ───────────────────────────────────────────────────────────────────────────
//
// The catalog is itself a B+Tree whose
//   key   = "tenant\x00tablename"
//   value = JSON-encoded CatalogEntry
//
// The catalog root page ID is stored in the superblock (CatalogRoot).

// CatalogEntry is the value stored in the system catalog B+Tree.
type CatalogEntry struct {
	Tenant            string          `json:"tenant"`
	Table             string          `json:"table"`
	RootPageID        PageID          `json:"root_page_id"`
	Columns           []CatalogColumn `json:"columns"`
	Indexes           []IndexInfo     `json:"indexes,omitempty"`
	RowCount          int64           `json:"row_count"`
	Version           int             `json:"version"`
	StructVersion     int             `json:"struct_version,omitempty"`
	AutoIncrementLast int64           `json:"auto_increment_last,omitempty"`
	FTSIndexes        []byte          `json:"fts_indexes,omitempty"`
	VectorIndexes     []byte          `json:"vector_indexes,omitempty"`
}

// IndexInfo identifies one persistent secondary-index B+Tree. Entries are
// supplied only while building a table; root and schema are persisted in the
// catalog and are sufficient for immutable seeks after reopening the file.
type IndexInfo struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns"`
	Unique     bool     `json:"unique"`
	RootPageID PageID   `json:"root_page_id"`
	// Older batch writers maintained only unique indexes. For other
	// indexes the reader needs proof that postings cover every row.
	IndexedRows int64 `json:"indexed_rows,omitempty"`
	// SequenceStart is present only for a complete unique integer index
	// whose key at physical position i is SequenceStart + i.
	SequenceStart *int64       `json:"sequence_start,omitempty"`
	Entries       []IndexEntry `json:"-"`
}

// IndexEntry maps one canonical key to row IDs in table order.
type IndexEntry struct {
	Key    []byte
	RowIDs []int
}

// CatalogColumn describes a column in the system catalog.
type CatalogColumn struct {
	NotNull       bool   `json:"not_null,omitempty"`
	StrictJSON    bool   `json:"strict_json,omitempty"`
	AutoIncrement bool   `json:"auto_increment,omitempty"`
	Name          string `json:"name"`
	Type          int    `json:"type"`       // ColType as int
	Constraint    int    `json:"constraint"` // ConstraintType as int
	FKTable       string `json:"fk_table,omitempty"`
	FKColumn      string `json:"fk_col,omitempty"`
	PtrTable      string `json:"ptr_table,omitempty"`
}

// catalogKey constructs the catalog lookup key.
func catalogKey(tenant, table string) []byte {
	return []byte(strings.ToLower(tenant) + "\x00" + strings.ToLower(table))
}

// Catalog manages the system catalog B+Tree.
type Catalog struct {
	mu    sync.RWMutex
	pager *Pager
	tree  *BTree
}

// OpenCatalog opens or creates the system catalog.
func OpenCatalog(p *Pager, txID TxID) (*Catalog, error) {
	sb := p.Superblock()
	cat := &Catalog{pager: p}

	if sb.CatalogRoot == InvalidPageID {
		// Brand new database — create catalog tree.
		bt, err := CreateBTree(p, txID)
		if err != nil {
			return nil, fmt.Errorf("create catalog tree: %w", err)
		}
		cat.tree = bt
		p.UpdateSuperblock(func(s *Superblock) {
			s.CatalogRoot = bt.Root()
		})
	} else {
		cat.tree = NewBTree(p, sb.CatalogRoot)
	}
	return cat, nil
}

// PutEntry upserts a catalog entry within the given transaction.
func (c *Catalog) PutEntry(txID TxID, entry CatalogEntry) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := catalogKey(entry.Tenant, entry.Table)
	val, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return c.tree.Insert(txID, key, val)
}

// GetEntry retrieves a catalog entry. Returns nil if not found.
func (c *Catalog) GetEntry(tenant, table string) (*CatalogEntry, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var entry CatalogEntry
	found, err := c.tree.GetValue(catalogKey(tenant, table), func(value []byte) error {
		return json.Unmarshal(value, &entry)
	})
	if err != nil || !found {
		return nil, err
	}
	return &entry, nil
}

// DeleteEntry removes a catalog entry within the given transaction.
func (c *Catalog) DeleteEntry(txID TxID, tenant, table string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	_, err := c.tree.Delete(txID, catalogKey(tenant, table))
	return err
}

// ListTables returns all table names for a tenant.
func (c *Catalog) ListTables(tenant string) ([]string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	prefix := []byte(strings.ToLower(tenant) + "\x00")
	var names []string
	err := c.tree.ScanRange(prefix, nil, func(key, val []byte) bool {
		// Check prefix match.
		if len(key) < len(prefix) || string(key[:len(prefix)]) != string(prefix) {
			return false // past our tenant
		}
		tableName := string(key[len(prefix):])
		names = append(names, tableName)
		return true
	})
	sort.Strings(names)
	return names, err
}

// Root returns the catalog tree's root page ID.
func (c *Catalog) Root() PageID { return c.tree.Root() }

// ───────────────────────────────────────────────────────────────────────────
// Table serialization to/from B+Tree
// ───────────────────────────────────────────────────────────────────────────
//
// Row data for each table is stored in its own B+Tree:
//   key   = 8-byte big-endian row ID (uint64)
//   value = JSON-encoded row ([]any)
//
// This is simple and correct for V1. Future versions can use a binary
// row format for better performance.

// RowKey creates a B+Tree key from a row index.
func RowKey(rowID int64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(rowID))
	return buf[:]
}

// ParseRowKey extracts the row ID from a B+Tree key.
func ParseRowKey(key []byte) int64 {
	return int64(binary.BigEndian.Uint64(key))
}
