package layer

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"slices"

	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

const (
	dirTreeFanout         = 64
	dirTreeMaxDepth       = 10
	dirLeafSplitThreshold = 64
)

func hashDirName(name string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	return h.Sum64()
}

func dirHashSlot(h uint64, depth int) int {
	return int((h >> (uint(depth) * 6)) & 63)
}

func dirInternalLevel(depth int) int16 {
	return int16(dirTreeMaxDepth - depth)
}

func dirDepthFromLevel(level int16) int {
	return dirTreeMaxDepth - int(level)
}

func unmarshalDirEntries(raw []byte) (map[string]uint64, error) {
	if len(raw) == 0 {
		return map[string]uint64{}, nil
	}
	var entries map[string]uint64
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, fmt.Errorf("%w: unmarshal dir entries: %w", ErrIntegrityMismatch, err)
	}
	if entries == nil {
		return map[string]uint64{}, nil
	}
	return entries, nil
}

func marshalDirEntries(entries map[string]uint64) ([]byte, error) {
	if len(entries) == 0 {
		return []byte("{}"), nil
	}
	raw, err := json.Marshal(entries)
	if err != nil {
		return nil, fmt.Errorf("layer: marshal dir entries: %w", err)
	}
	return raw, nil
}

func dirLookup(ctx context.Context, q *sqlcgen.Queries, rootID int64, name string) (Ino, bool, error) {
	if rootID <= 0 {
		return 0, false, nil
	}
	h := hashDirName(name)
	curID := rootID
	for {
		node, err := q.GetDirNode(ctx, curID)
		if err != nil {
			return 0, false, err
		}
		if node.Level == 0 {
			entries, err := unmarshalDirEntries(node.Entries)
			if err != nil {
				return 0, false, err
			}
			ino, ok := entries[name]
			if !ok {
				return 0, false, nil
			}
			return Ino(ino), true, nil
		}
		depth := dirDepthFromLevel(node.Level)
		slot := dirHashSlot(h, depth)
		nextID := node.Children[slot]
		if nextID == 0 {
			return 0, false, nil
		}
		curID = nextID
	}
}

type dirTarget struct {
	rootID int64
	name   string
}

type dirPathCursor struct {
	rootIdx    int
	hash       uint64
	curNodeID  int64
	parentNode *sqlcgen.LayerDirNode
	parentSlot int
	done       bool
}

func dirTreeEnsureExclusive(
	ctx context.Context,
	q *sqlcgen.Queries,
	incRoots map[int64]int64,
	decRoots map[int64]int64,
	targets []dirTarget,
) ([]int64, error) {
	outRoots := make([]int64, len(targets))
	cursors := make([]dirPathCursor, len(targets))
	for idx, t := range targets {
		outRoots[idx] = t.rootID
		cursors[idx] = dirPathCursor{
			rootIdx:   idx,
			hash:      hashDirName(t.name),
			curNodeID: t.rootID,
			done:      t.rootID <= 0,
		}
	}

	curInc := make(map[int64]int64, len(incRoots))
	for id, d := range incRoots {
		if id > 0 && d > 0 {
			curInc[id] += d
		}
	}
	curDec := make(map[int64]int64, len(decRoots))
	for id, d := range decRoots {
		if id > 0 && d > 0 {
			curDec[id] += d
		}
	}

	for depth := 0; depth <= dirTreeMaxDepth; depth++ {
		pathSet := make(map[int64]struct{}, len(cursors))
		pathIDs := make([]int64, 0, len(cursors))
		for i := range cursors {
			if cursors[i].done || cursors[i].curNodeID <= 0 {
				continue
			}
			nid := cursors[i].curNodeID
			if _, seen := pathSet[nid]; !seen {
				pathSet[nid] = struct{}{}
				pathIDs = append(pathIDs, nid)
			}
		}
		slices.Sort(pathIDs)

		if len(curInc) == 0 && len(curDec) == 0 && len(pathIDs) == 0 {
			break
		}

		lockedNodes, deletedFromDec, err := stepDirNodesOrdered(ctx, q, curInc, curDec, pathIDs)
		if err != nil {
			return nil, err
		}

		nextInc := make(map[int64]int64)
		nextDec := make(map[int64]int64)
		for _, del := range deletedFromDec {
			if del.Level > 0 {
				for _, cid := range del.Children {
					if cid > 0 {
						nextDec[cid]++
					}
				}
			}
		}

		var cowDecIDs []int64
		var cowDecDeltas []int64
		exclusiveNodes := make(map[int64]*sqlcgen.LayerDirNode, len(pathIDs))
		dirtyParents := make(map[int64]*sqlcgen.LayerDirNode)

		for _, pid := range pathIDs {
			node := lockedNodes[pid]
			if node.RefCount > 1 {
				var clone sqlcgen.LayerDirNode
				if node.Level == 0 {
					clone, err = q.InsertDirNode(ctx, sqlcgen.InsertDirNodeParams{
						RefCount: 1,
						Level:    0,
						Children: nil,
						Entries:  slices.Clone(node.Entries),
					})
				} else {
					clone, err = q.InsertDirNode(ctx, sqlcgen.InsertDirNodeParams{
						RefCount: 1,
						Level:    node.Level,
						Children: slices.Clone(node.Children),
						Entries:  nil,
					})
				}
				if err != nil {
					return nil, err
				}
				cowDecIDs = append(cowDecIDs, node.ID)
				cowDecDeltas = append(cowDecDeltas, 1)
				if clone.Level > 0 {
					for _, cid := range clone.Children {
						if cid > 0 {
							nextInc[cid]++
						}
					}
				}
				cloneCopy := clone
				exclusiveNodes[pid] = &cloneCopy

				if depth == 0 {
					for i := range cursors {
						if !cursors[i].done && cursors[i].curNodeID == pid {
							outRoots[cursors[i].rootIdx] = cloneCopy.ID
						}
					}
				} else {
					for i := range cursors {
						if !cursors[i].done && cursors[i].curNodeID == pid {
							p := cursors[i].parentNode
							p.Children[cursors[i].parentSlot] = cloneCopy.ID
							dirtyParents[p.ID] = p
						}
					}
				}
			} else {
				nodeCopy := node
				exclusiveNodes[pid] = &nodeCopy
			}
		}

		if len(cowDecIDs) > 0 {
			deleted, err := q.DecDirNodeRefs(ctx, sqlcgen.DecDirNodeRefsParams{
				Ids:    cowDecIDs,
				Deltas: cowDecDeltas,
			})
			if err != nil {
				return nil, err
			}
			if len(deleted) > 0 {
				return nil, fmt.Errorf("%w: unexpected deletion of shared dir_node during CoW", ErrIntegrityMismatch)
			}
		}

		for _, p := range dirtyParents {
			if err := q.UpdateDirNodeInternal(ctx, sqlcgen.UpdateDirNodeInternalParams{
				ID:       p.ID,
				Level:    p.Level,
				Children: p.Children,
			}); err != nil {
				return nil, err
			}
		}

		for i := range cursors {
			if cursors[i].done {
				continue
			}
			exNode := exclusiveNodes[cursors[i].curNodeID]
			if exNode.Level == 0 {
				cursors[i].done = true
				continue
			}
			slot := dirHashSlot(cursors[i].hash, depth)
			childID := exNode.Children[slot]
			if childID == 0 {

				cursors[i].done = true
				continue
			}
			cursors[i].parentNode = exNode
			cursors[i].parentSlot = slot
			cursors[i].curNodeID = childID
		}

		curInc = nextInc
		curDec = nextDec
	}

	return outRoots, nil
}

func stepDirNodesOrdered(
	ctx context.Context,
	q *sqlcgen.Queries,
	incMap map[int64]int64,
	decMap map[int64]int64,
	sortedPathIDs []int64,
) (map[int64]sqlcgen.LayerDirNode, []sqlcgen.DecDirNodeRefsRow, error) {

	idSet := make(map[int64]struct{}, len(incMap)+len(decMap)+len(sortedPathIDs))
	pathSet := make(map[int64]struct{}, len(sortedPathIDs))
	for id, d := range incMap {
		if id > 0 && d > 0 {
			idSet[id] = struct{}{}
		}
	}
	for id, d := range decMap {
		if id > 0 && d > 0 {
			idSet[id] = struct{}{}
		}
	}
	for _, id := range sortedPathIDs {
		if id > 0 {
			idSet[id] = struct{}{}
			pathSet[id] = struct{}{}
		}
	}

	allIDs := make([]int64, 0, len(idSet))
	for id := range idSet {
		allIDs = append(allIDs, id)
	}
	slices.Sort(allIDs)

	locked := make(map[int64]sqlcgen.LayerDirNode, len(sortedPathIDs))
	var deletedAll []sqlcgen.DecDirNodeRefsRow

	i := 0
	for i < len(allIDs) {
		id := allIDs[i]
		inc := incMap[id]
		dec := decMap[id]
		_, isPath := pathSet[id]

		if isPath || (inc > 0 && dec > 0) {
			net := inc - dec
			if net > 0 {
				if err := q.IncDirNodeRefs(ctx, sqlcgen.IncDirNodeRefsParams{
					Ids:    []int64{id},
					Deltas: []int64{net},
				}); err != nil {
					return nil, nil, err
				}
			} else if net < 0 {
				del, err := q.DecDirNodeRefs(ctx, sqlcgen.DecDirNodeRefsParams{
					Ids:    []int64{id},
					Deltas: []int64{-net},
				})
				if err != nil {
					return nil, nil, err
				}
				deletedAll = append(deletedAll, del...)
			}
			if isPath {
				node, err := q.GetDirNodeForUpdate(ctx, id)
				if err != nil {
					return nil, nil, err
				}
				locked[id] = node
			}
			i++
			continue
		}

		if inc > 0 {
			runIDs := []int64{id}
			runDeltas := []int64{inc}
			j := i + 1
			for j < len(allIDs) {
				nid := allIDs[j]
				if _, np := pathSet[nid]; np || incMap[nid] <= 0 || decMap[nid] > 0 {
					break
				}
				runIDs = append(runIDs, nid)
				runDeltas = append(runDeltas, incMap[nid])
				j++
			}
			if err := q.IncDirNodeRefs(ctx, sqlcgen.IncDirNodeRefsParams{
				Ids:    runIDs,
				Deltas: runDeltas,
			}); err != nil {
				return nil, nil, err
			}
			i = j
			continue
		}

		if dec > 0 {
			runIDs := []int64{id}
			runDeltas := []int64{dec}
			j := i + 1
			for j < len(allIDs) {
				nid := allIDs[j]
				if _, np := pathSet[nid]; np || decMap[nid] <= 0 || incMap[nid] > 0 {
					break
				}
				runIDs = append(runIDs, nid)
				runDeltas = append(runDeltas, decMap[nid])
				j++
			}
			del, err := q.DecDirNodeRefs(ctx, sqlcgen.DecDirNodeRefsParams{
				Ids:    runIDs,
				Deltas: runDeltas,
			})
			if err != nil {
				return nil, nil, err
			}
			deletedAll = append(deletedAll, del...)
			i = j
			continue
		}

		i++
	}

	return locked, deletedAll, nil
}

func dirSetExclusive(ctx context.Context, q *sqlcgen.Queries, rootID int64, name string, childIno Ino) (int64, error) {
	if rootID <= 0 {
		raw, err := marshalDirEntries(map[string]uint64{name: uint64(childIno)})
		if err != nil {
			return 0, err
		}
		leaf, err := q.InsertDirNode(ctx, sqlcgen.InsertDirNodeParams{
			RefCount: 1,
			Level:    0,
			Children: nil,
			Entries:  raw,
		})
		if err != nil {
			return 0, err
		}
		return leaf.ID, nil
	}

	h := hashDirName(name)
	curID := rootID
	for depth := 0; depth <= dirTreeMaxDepth; depth++ {
		node, err := q.GetDirNode(ctx, curID)
		if err != nil {
			return 0, err
		}
		if node.RefCount != 1 {
			return 0, fmt.Errorf("%w: dir_node %d expected exclusive ref_count=1, got %d", ErrIntegrityMismatch, node.ID, node.RefCount)
		}
		if node.Level == 0 {
			entries, err := unmarshalDirEntries(node.Entries)
			if err != nil {
				return 0, err
			}
			entries[name] = uint64(childIno)
			if len(entries) <= dirLeafSplitThreshold || depth >= dirTreeMaxDepth {
				raw, err := marshalDirEntries(entries)
				if err != nil {
					return 0, err
				}
				if err := q.UpdateDirNodeLeaf(ctx, sqlcgen.UpdateDirNodeLeafParams{
					ID:      node.ID,
					Entries: raw,
				}); err != nil {
					return 0, err
				}
				return rootID, nil
			}
			if err := splitExclusiveDirLeaf(ctx, q, node.ID, depth, entries); err != nil {
				return 0, err
			}
			return rootID, nil
		}

		slot := dirHashSlot(h, depth)
		nextID := node.Children[slot]
		if nextID == 0 {
			raw, err := marshalDirEntries(map[string]uint64{name: uint64(childIno)})
			if err != nil {
				return 0, err
			}
			leaf, err := q.InsertDirNode(ctx, sqlcgen.InsertDirNodeParams{
				RefCount: 1,
				Level:    0,
				Children: nil,
				Entries:  raw,
			})
			if err != nil {
				return 0, err
			}
			children := slices.Clone(node.Children)
			children[slot] = leaf.ID
			if err := q.UpdateDirNodeInternal(ctx, sqlcgen.UpdateDirNodeInternalParams{
				ID:       node.ID,
				Level:    node.Level,
				Children: children,
			}); err != nil {
				return 0, err
			}
			return rootID, nil
		}
		curID = nextID
	}
	return 0, fmt.Errorf("%w: exceeded max dir depth", ErrIntegrityMismatch)
}

func splitExclusiveDirLeaf(
	ctx context.Context,
	q *sqlcgen.Queries,
	nodeID int64,
	depth int,
	entries map[string]uint64,
) error {
	buckets := make([]map[string]uint64, dirTreeFanout)
	for name, ino := range entries {
		slot := dirHashSlot(hashDirName(name), depth)
		if buckets[slot] == nil {
			buckets[slot] = make(map[string]uint64)
		}
		buckets[slot][name] = ino
	}

	children := make([]int64, dirTreeFanout)
	for slot, bucket := range buckets {
		if len(bucket) == 0 {
			continue
		}
		childID, err := insertDirSubtreeFromEntries(ctx, q, depth+1, bucket)
		if err != nil {
			return err
		}
		children[slot] = childID
	}

	return q.UpdateDirNodeInternal(ctx, sqlcgen.UpdateDirNodeInternalParams{
		ID:       nodeID,
		Level:    dirInternalLevel(depth),
		Children: children,
	})
}

func insertDirSubtreeFromEntries(
	ctx context.Context,
	q *sqlcgen.Queries,
	depth int,
	entries map[string]uint64,
) (int64, error) {
	if len(entries) <= dirLeafSplitThreshold || depth >= dirTreeMaxDepth {
		raw, err := marshalDirEntries(entries)
		if err != nil {
			return 0, err
		}
		leaf, err := q.InsertDirNode(ctx, sqlcgen.InsertDirNodeParams{
			RefCount: 1,
			Level:    0,
			Children: nil,
			Entries:  raw,
		})
		if err != nil {
			return 0, err
		}
		return leaf.ID, nil
	}

	buckets := make([]map[string]uint64, dirTreeFanout)
	for name, ino := range entries {
		slot := dirHashSlot(hashDirName(name), depth)
		if buckets[slot] == nil {
			buckets[slot] = make(map[string]uint64)
		}
		buckets[slot][name] = ino
	}
	children := make([]int64, dirTreeFanout)
	for slot, bucket := range buckets {
		if len(bucket) == 0 {
			continue
		}
		cid, err := insertDirSubtreeFromEntries(ctx, q, depth+1, bucket)
		if err != nil {
			return 0, err
		}
		children[slot] = cid
	}
	internal, err := q.InsertDirNode(ctx, sqlcgen.InsertDirNodeParams{
		RefCount: 1,
		Level:    dirInternalLevel(depth),
		Children: children,
		Entries:  nil,
	})
	if err != nil {
		return 0, err
	}
	return internal.ID, nil
}

func dirDeleteExclusive(ctx context.Context, q *sqlcgen.Queries, rootID int64, name string) (newRootID int64, obsoleteRootID int64, err error) {
	if rootID <= 0 {
		return 0, 0, ErrNotFound
	}
	type step struct {
		node sqlcgen.LayerDirNode
		slot int
	}

	h := hashDirName(name)
	curID := rootID
	var ancestors []step

	for depth := 0; depth <= dirTreeMaxDepth; depth++ {
		node, err := q.GetDirNode(ctx, curID)
		if err != nil {
			return 0, 0, err
		}
		if node.RefCount != 1 {
			return 0, 0, fmt.Errorf("%w: dir_node %d expected exclusive ref_count=1, got %d", ErrIntegrityMismatch, node.ID, node.RefCount)
		}
		if node.Level == 0 {
			entries, err := unmarshalDirEntries(node.Entries)
			if err != nil {
				return 0, 0, err
			}
			delete(entries, name)

			if len(entries) > 0 {
				raw, err := marshalDirEntries(entries)
				if err != nil {
					return 0, 0, err
				}
				if err := q.UpdateDirNodeLeaf(ctx, sqlcgen.UpdateDirNodeLeafParams{
					ID:      node.ID,
					Entries: raw,
				}); err != nil {
					return 0, 0, err
				}
				return rootID, 0, nil
			}

			if len(ancestors) == 0 {

				return 0, node.ID, nil
			}

			if _, err := q.DecDirNodeRefs(ctx, sqlcgen.DecDirNodeRefsParams{
				Ids:    []int64{node.ID},
				Deltas: []int64{1},
			}); err != nil {
				return 0, 0, err
			}

			for i := len(ancestors) - 1; i >= 0; i-- {
				anc := &ancestors[i]
				anc.node.Children[anc.slot] = 0
				hasChild := false
				for _, cid := range anc.node.Children {
					if cid > 0 {
						hasChild = true
						break
					}
				}
				if hasChild {
					if err := q.UpdateDirNodeInternal(ctx, sqlcgen.UpdateDirNodeInternalParams{
						ID:       anc.node.ID,
						Level:    anc.node.Level,
						Children: anc.node.Children,
					}); err != nil {
						return 0, 0, err
					}
					return rootID, 0, nil
				}
				if i == 0 {

					return 0, anc.node.ID, nil
				}
				if _, err := q.DecDirNodeRefs(ctx, sqlcgen.DecDirNodeRefsParams{
					Ids:    []int64{anc.node.ID},
					Deltas: []int64{1},
				}); err != nil {
					return 0, 0, err
				}
			}
			return 0, rootID, nil
		}

		slot := dirHashSlot(h, depth)
		nextID := node.Children[slot]
		if nextID == 0 {
			return 0, 0, ErrNotFound
		}
		ancestors = append(ancestors, step{node: node, slot: slot})
		curID = nextID
	}
	return 0, 0, ErrNotFound
}
