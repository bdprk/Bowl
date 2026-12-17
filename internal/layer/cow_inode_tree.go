package layer

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

const (
	inodeTreeFanout   = 64
	inodeTreeMaxLevel = 10
)

func inodeTreeFits(ino Ino, level int16) bool {
	if level >= inodeTreeMaxLevel {
		return true
	}
	return (uint64(ino) >> (uint(level+1) * 6)) == 0
}

func inodeTreeSlot(ino Ino, level int16) int {
	return int((uint64(ino) >> (uint(level) * 6)) & 63)
}

type inodeTreePrepared struct {
	rootID           int64
	rootChanged      bool
	leaves           map[Ino]*sqlcgen.LayerInodeTreeNode
	pendingInodeIncs map[int64]int64
}

func (p *inodeTreePrepared) inodeID(ino Ino) int64 {
	leaf := p.leaves[ino]
	if leaf == nil {
		return 0
	}
	return leaf.Children[inodeTreeSlot(ino, 0)]
}

func (p *inodeTreePrepared) setInodeID(ctx context.Context, q *sqlcgen.Queries, ino Ino, inodeID int64) error {
	leaf := p.leaves[ino]
	if leaf == nil {
		return fmt.Errorf("%w: missing prepared leaf for ino %d", ErrIntegrityMismatch, ino)
	}
	slot := inodeTreeSlot(ino, 0)
	if leaf.Children[slot] == inodeID {
		return nil
	}
	leaf.Children[slot] = inodeID
	return q.UpdateInodeTreeNodeChildren(ctx, sqlcgen.UpdateInodeTreeNodeChildrenParams{
		ID:       leaf.ID,
		Children: leaf.Children,
	})
}

func ensureInodeTreePaths(
	ctx context.Context,
	q *sqlcgen.Queries,
	layerRow *sqlcgen.LayerLayer,
	inos []Ino,
) (*inodeTreePrepared, error) {
	if len(inos) == 0 {
		return &inodeTreePrepared{
			rootID:           layerRow.InodeTreeRoot,
			leaves:           map[Ino]*sqlcgen.LayerInodeTreeNode{},
			pendingInodeIncs: map[int64]int64{},
		}, nil
	}

	uniqInos := slices.Clone(inos)
	slices.Sort(uniqInos)
	uniqInos = slices.Compact(uniqInos)
	maxIno := uniqInos[len(uniqInos)-1]

	rootMeta, err := q.GetInodeTreeNode(ctx, layerRow.InodeTreeRoot)
	if err != nil {
		return nil, err
	}

	curRootID := rootMeta.ID
	curLevel := rootMeta.Level
	rootChanged := false

	for !inodeTreeFits(maxIno, curLevel) {
		if curLevel >= inodeTreeMaxLevel {
			return nil, fmt.Errorf("%w: inode number %d exceeds tree capacity", ErrInvalidInput, maxIno)
		}
		children := make([]int64, inodeTreeFanout)
		children[0] = curRootID
		newRoot, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
			RefCount: 1,
			Level:    curLevel + 1,
			Children: children,
		})
		if err != nil {
			return nil, err
		}
		curRootID = newRoot.ID
		curLevel = newRoot.Level
		rootChanged = true
	}

	curNodeID := make(map[Ino]int64, len(uniqInos))
	parentNode := make(map[Ino]*sqlcgen.LayerInodeTreeNode, len(uniqInos))
	parentSlot := make(map[Ino]int, len(uniqInos))
	for _, ino := range uniqInos {
		curNodeID[ino] = curRootID
	}

	pendingInc := make(map[int64]int64)
	leaves := make(map[Ino]*sqlcgen.LayerInodeTreeNode, len(uniqInos))
	var pendingInodeIncs map[int64]int64

	for level := curLevel; level >= 0; level-- {
		pathNodeSet := make(map[int64]struct{}, len(uniqInos))
		pathNodeIDs := make([]int64, 0, len(uniqInos))
		for _, ino := range uniqInos {
			nid := curNodeID[ino]
			if _, seen := pathNodeSet[nid]; !seen {
				pathNodeSet[nid] = struct{}{}
				pathNodeIDs = append(pathNodeIDs, nid)
			}
		}
		slices.Sort(pathNodeIDs)

		lockedNodes, err := lockInodeTreeNodesOrdered(ctx, q, pendingInc, pathNodeIDs)
		if err != nil {
			return nil, err
		}

		var decIDs []int64
		var decDeltas []int64
		nextPendingInc := make(map[int64]int64)
		exclusiveNodes := make(map[int64]*sqlcgen.LayerInodeTreeNode, len(pathNodeIDs))
		dirtyParents := make(map[int64]*sqlcgen.LayerInodeTreeNode)

		for _, pid := range pathNodeIDs {
			node := lockedNodes[pid]
			if node.RefCount > 1 {
				clone, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
					RefCount: 1,
					Level:    node.Level,
					Children: slices.Clone(node.Children),
				})
				if err != nil {
					return nil, err
				}
				decIDs = append(decIDs, node.ID)
				decDeltas = append(decDeltas, 1)
				for _, cid := range clone.Children {
					if cid > 0 {
						nextPendingInc[cid]++
					}
				}
				cloneCopy := clone
				exclusiveNodes[pid] = &cloneCopy

				if level == curLevel {
					curRootID = cloneCopy.ID
					rootChanged = true
				} else {
					for _, ino := range uniqInos {
						if curNodeID[ino] == pid {
							p := parentNode[ino]
							p.Children[parentSlot[ino]] = cloneCopy.ID
							dirtyParents[p.ID] = p
						}
					}
				}
			} else {
				nodeCopy := node
				exclusiveNodes[pid] = &nodeCopy
			}
		}

		if len(decIDs) > 0 {
			deleted, err := q.DecInodeTreeNodeRefs(ctx, sqlcgen.DecInodeTreeNodeRefsParams{
				Ids:    decIDs,
				Deltas: decDeltas,
			})
			if err != nil {
				return nil, err
			}
			if len(deleted) > 0 {
				return nil, fmt.Errorf("%w: unexpected deletion of shared inode_tree_node during CoW", ErrIntegrityMismatch)
			}
		}

		for _, p := range dirtyParents {
			if err := q.UpdateInodeTreeNodeChildren(ctx, sqlcgen.UpdateInodeTreeNodeChildrenParams{
				ID:       p.ID,
				Children: p.Children,
			}); err != nil {
				return nil, err
			}
		}

		if level > 0 {
			dirtyCur := make(map[int64]*sqlcgen.LayerInodeTreeNode)
			for _, ino := range uniqInos {
				exNode := exclusiveNodes[curNodeID[ino]]
				slot := inodeTreeSlot(ino, level)
				childID := exNode.Children[slot]
				if childID == 0 {
					newChild, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
						RefCount: 1,
						Level:    level - 1,
						Children: make([]int64, inodeTreeFanout),
					})
					if err != nil {
						return nil, err
					}
					exNode.Children[slot] = newChild.ID
					dirtyCur[exNode.ID] = exNode
					childID = newChild.ID
				}
				parentNode[ino] = exNode
				parentSlot[ino] = slot
				curNodeID[ino] = childID
			}
			for _, n := range dirtyCur {
				if err := q.UpdateInodeTreeNodeChildren(ctx, sqlcgen.UpdateInodeTreeNodeChildrenParams{
					ID:       n.ID,
					Children: n.Children,
				}); err != nil {
					return nil, err
				}
			}
			pendingInc = nextPendingInc
		} else {
			for _, ino := range uniqInos {
				leaves[ino] = exclusiveNodes[curNodeID[ino]]
			}
			pendingInodeIncs = nextPendingInc
		}
	}

	layerRow.InodeTreeRoot = curRootID
	return &inodeTreePrepared{
		rootID:           curRootID,
		rootChanged:      rootChanged,
		leaves:           leaves,
		pendingInodeIncs: pendingInodeIncs,
	}, nil
}

func lockInodeTreeNodesOrdered(
	ctx context.Context,
	q *sqlcgen.Queries,
	pendingInc map[int64]int64,
	sortedPathIDs []int64,
) (map[int64]sqlcgen.LayerInodeTreeNode, error) {
	incIDs, incDeltas := sortedInt64MapEntries(pendingInc)
	locked := make(map[int64]sqlcgen.LayerInodeTreeNode, len(sortedPathIDs))

	i, j := 0, 0
	for i < len(incIDs) || j < len(sortedPathIDs) {
		batchStart := i
		if j < len(sortedPathIDs) {
			for i < len(incIDs) && incIDs[i] < sortedPathIDs[j] {
				i++
			}
		} else {
			i = len(incIDs)
		}
		if i > batchStart {
			if err := q.IncInodeTreeNodeRefs(ctx, sqlcgen.IncInodeTreeNodeRefsParams{
				Ids:    incIDs[batchStart:i],
				Deltas: incDeltas[batchStart:i],
			}); err != nil {
				return nil, err
			}
		}

		if j < len(sortedPathIDs) {
			pid := sortedPathIDs[j]
			if i < len(incIDs) && incIDs[i] == pid {
				if err := q.IncInodeTreeNodeRefs(ctx, sqlcgen.IncInodeTreeNodeRefsParams{
					Ids:    []int64{pid},
					Deltas: []int64{incDeltas[i]},
				}); err != nil {
					return nil, err
				}
				i++
			}
			node, err := q.GetInodeTreeNodeForUpdate(ctx, pid)
			if err != nil {
				return nil, err
			}
			locked[pid] = node
			j++
		}
	}
	return locked, nil
}

func lockInodesOrdered(
	ctx context.Context,
	q *sqlcgen.Queries,
	pendingInodeIncs map[int64]int64,
	targetInodeIDs []int64,
) (map[int64]sqlcgen.LayerInode, error) {
	sortedTargets := make([]int64, 0, len(targetInodeIDs))
	for _, id := range targetInodeIDs {
		if id > 0 {
			sortedTargets = append(sortedTargets, id)
		}
	}
	slices.Sort(sortedTargets)
	sortedTargets = slices.Compact(sortedTargets)

	incIDs, incDeltas := sortedInt64MapEntries(pendingInodeIncs)
	locked := make(map[int64]sqlcgen.LayerInode, len(sortedTargets))

	i, j := 0, 0
	for i < len(incIDs) || j < len(sortedTargets) {
		batchStart := i
		if j < len(sortedTargets) {
			for i < len(incIDs) && incIDs[i] < sortedTargets[j] {
				i++
			}
		} else {
			i = len(incIDs)
		}
		if i > batchStart {
			if err := q.IncInodeRefs(ctx, sqlcgen.IncInodeRefsParams{
				Ids:    incIDs[batchStart:i],
				Deltas: incDeltas[batchStart:i],
			}); err != nil {
				return nil, err
			}
		}

		if j < len(sortedTargets) {
			tid := sortedTargets[j]
			if i < len(incIDs) && incIDs[i] == tid {
				if err := q.IncInodeRefs(ctx, sqlcgen.IncInodeRefsParams{
					Ids:    []int64{tid},
					Deltas: []int64{incDeltas[i]},
				}); err != nil {
					return nil, err
				}
				i++
			}
			row, err := q.GetInodeForUpdate(ctx, tid)
			if err != nil {
				return nil, err
			}
			locked[tid] = row
			j++
		}
	}
	return locked, nil
}

func cowInodeForMutation(
	ctx context.Context,
	q *sqlcgen.Queries,
	prepared *inodeTreePrepared,
	row sqlcgen.LayerInode,
) (sqlcgen.LayerInode, bool, error) {
	if row.RefCount == 1 {
		return row, false, nil
	}

	clone, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
		RefCount:      1,
		Ino:           row.Ino,
		Kind:          row.Kind,
		Mode:          row.Mode,
		Uid:           row.Uid,
		Gid:           row.Gid,
		Nlink:         row.Nlink,
		Size:          row.Size,
		Rdev:          row.Rdev,
		AtimeNs:       row.AtimeNs,
		MtimeNs:       row.MtimeNs,
		CtimeNs:       row.CtimeNs,
		ParentIno:     row.ParentIno,
		EntryCount:    row.EntryCount,
		DirRootID:     pgtype.Int8{Valid: false},
		SymlinkTarget: row.SymlinkTarget,
		Xattrs:        slices.Clone(row.Xattrs),
		Extents:       slices.Clone(row.Extents),
		ObjectKeys:    slices.Clone(row.ObjectKeys),
	})
	if err != nil {
		return sqlcgen.LayerInode{}, false, err
	}
	clone.DirRootID = row.DirRootID
	if err := prepared.setInodeID(ctx, q, Ino(row.Ino), clone.ID); err != nil {
		return sqlcgen.LayerInode{}, false, err
	}
	deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
		Ids:    []int64{row.ID},
		Deltas: []int64{1},
	})
	if err != nil {
		return sqlcgen.LayerInode{}, false, err
	}
	if len(deleted) > 0 {
		return sqlcgen.LayerInode{}, false, fmt.Errorf("%w: unexpected deletion of shared inode %d during CoW", ErrIntegrityMismatch, row.ID)
	}
	return clone, true, nil
}

func updateInodeRow(ctx context.Context, q *sqlcgen.Queries, row sqlcgen.LayerInode) error {
	objKeys := row.ObjectKeys
	if objKeys == nil {
		objKeys = []string{}
	}
	xattrs := row.Xattrs
	if len(xattrs) == 0 {
		xattrs = []byte("{}")
	}
	extents := row.Extents
	if len(extents) == 0 {
		extents = []byte("[]")
	}
	return q.UpdateInode(ctx, sqlcgen.UpdateInodeParams{
		ID:            row.ID,
		Mode:          row.Mode,
		Uid:           row.Uid,
		Gid:           row.Gid,
		Nlink:         row.Nlink,
		Size:          row.Size,
		Rdev:          row.Rdev,
		AtimeNs:       row.AtimeNs,
		MtimeNs:       row.MtimeNs,
		CtimeNs:       row.CtimeNs,
		ParentIno:     row.ParentIno,
		EntryCount:    row.EntryCount,
		DirRootID:     row.DirRootID,
		SymlinkTarget: row.SymlinkTarget,
		Xattrs:        xattrs,
		Extents:       extents,
		ObjectKeys:    objKeys,
	})
}
