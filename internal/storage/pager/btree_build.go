package pager

// orderedTreeBuilder constructs a private tree from strictly increasing keys.
// It holds the rightmost leaf pinned until its records and sibling links are
// complete. The caller publishes the root only after finish succeeds.
type orderedTreeBuilder struct {
	tree   *BTree
	txID   TxID
	leafID PageID
	leaf   *BTreePage
}

func newOrderedTreeBuilder(p *Pager, txID TxID) *orderedTreeBuilder {
	id, buf := p.AllocPage()
	return &orderedTreeBuilder{tree: NewBTree(p, id), txID: txID, leafID: id, leaf: InitBTreePage(buf, id, true)}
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
	rightID, rightBuf := p.AllocPage()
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
