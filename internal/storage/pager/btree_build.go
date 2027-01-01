package pager

import "bytes"

// orderedTreeBuilder builds or extends a tree with strictly increasing keys.
// It holds the rightmost leaf pinned until its records and sibling links are
// complete. The caller must have exclusive access to the tree until finish.
type orderedTreeBuilder struct {
	tree   *BTree
	txID   TxID
	leafID PageID
	leaf   *BTreePage
}

func newOrderedTreeBuilder(p *Pager, txID TxID) *orderedTreeBuilder {
	id, buf := p.AllocPage()
	tree := NewBTree(p, id)
	tree.streamOverflow = p.wal == nil
	return &orderedTreeBuilder{tree: tree, txID: txID, leafID: id, leaf: InitBTreePage(buf, id, true)}
}

// resumeOrderedTreeBuilder reuses an existing leaf in a private artifact.
// A caller that has already checked ordered keys can pass their leaf ID.
func resumeOrderedTreeBuilder(tree *BTree, txID TxID, leafID PageID, firstKey []byte) (*orderedTreeBuilder, error) {
	var buf []byte
	var err error
	if leafID == InvalidPageID {
		leafID, buf, err = tree.findLeafPinned(firstKey)
	} else {
		buf, err = tree.pager.ReadPage(leafID)
	}
	if err != nil {
		return nil, err
	}
	leaf := WrapBTreePage(buf)
	if slots := leaf.slotCount(); leaf.NextLeaf() != InvalidPageID || (slots != 0 && bytes.Compare(leaf.leafKeyAt(slots-1), firstKey) >= 0) {
		tree.pager.UnpinPage(leafID)
		return nil, nil
	}
	tree.streamOverflow = tree.pager.wal == nil
	return &orderedTreeBuilder{tree: tree, txID: txID, leafID: leafID, leaf: leaf}, nil
}

func (b *orderedTreeBuilder) append(key, value []byte) error {
	entry, err := b.tree.makeLeafEntry(b.txID, key, value)
	if err != nil {
		return err
	}
	if b.leaf.freeSpace() < leafRecordSize(entry) {
		if err := b.advanceLeaf(key); err != nil {
			return err
		}
	}
	return b.leaf.insertLeafEntryAt(b.leaf.slotCount(), entry)
}

func (b *orderedTreeBuilder) advanceLeaf(firstKey []byte) error {
	var pathBuf [8]PageID
	path, err := b.tree.pathToLeaf(firstKey, pathBuf[:0])
	if err != nil {
		return err
	}
	leftID := b.leafID
	p := b.tree.pager
	rightID, rightBuf, err := p.allocOrderedLeaf()
	if err != nil {
		return err
	}
	right := InitBTreePage(rightBuf, rightID, true)
	right.SetPrevLeaf(leftID)
	b.leaf.SetNextLeaf(rightID)
	if err := p.writeTreePage(b.txID, leftID, b.leaf.buf); err != nil {
		p.UnpinPage(rightID)
		return err
	}
	b.releaseLeaf()
	b.leafID, b.leaf = rightID, right
	// firstKey belongs to the current input row and stays valid throughout
	// the parent update, which encodes its own copy.
	return b.tree.insertIntoParent(b.txID, path[:len(path)-1], leftID, firstKey, rightID)
}

func (b *orderedTreeBuilder) releaseLeaf() {
	if b.leaf != nil {
		b.tree.pager.UnpinPage(b.leafID)
		b.leaf = nil
	}
}

func (b *orderedTreeBuilder) finish() error {
	defer b.releaseLeaf()
	return b.tree.pager.writeTreePage(b.txID, b.leafID, b.leaf.buf)
}
