package layer

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

const (
	pendingSweepBatchSize = 256
	objectCleanupTimeout  = 10 * time.Second
)

func sortedInt64MapEntries(m map[int64]int64) ([]int64, []int64) {
	if len(m) == 0 {
		return nil, nil
	}
	ids := make([]int64, 0, len(m))
	for id, delta := range m {
		if id > 0 && delta > 0 {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	slices.Sort(ids)
	deltas := make([]int64, len(ids))
	for i, id := range ids {
		deltas[i] = m[id]
	}
	return ids, deltas
}

func sortedStringMapEntries(m map[string]int64) ([]string, []int64) {
	if len(m) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(m))
	for k, delta := range m {
		if k != "" && delta > 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	slices.Sort(keys)
	deltas := make([]int64, len(keys))
	for i, k := range keys {
		deltas[i] = m[k]
	}
	return keys, deltas
}

func releaseInodeTreeSubtree(ctx context.Context, q *sqlcgen.Queries, rootID int64, nowNS int64) ([]string, error) {
	if rootID <= 0 {
		return nil, nil
	}

	curNodeCounts := map[int64]int64{rootID: 1}
	inodeCounts := make(map[int64]int64)

	for len(curNodeCounts) > 0 {
		ids, deltas := sortedInt64MapEntries(curNodeCounts)
		if len(ids) == 0 {
			break
		}
		deleted, err := q.DecInodeTreeNodeRefs(ctx, sqlcgen.DecInodeTreeNodeRefsParams{
			Ids:    ids,
			Deltas: deltas,
		})
		if err != nil {
			return nil, err
		}

		nextNodeCounts := make(map[int64]int64)
		for _, row := range deleted {
			if row.Level > 0 {
				for _, childID := range row.Children {
					if childID > 0 {
						nextNodeCounts[childID]++
					}
				}
			} else {
				for _, inodeID := range row.Children {
					if inodeID > 0 {
						inodeCounts[inodeID]++
					}
				}
			}
		}
		curNodeCounts = nextNodeCounts
	}

	if len(inodeCounts) == 0 {
		return nil, nil
	}
	return releaseInodes(ctx, q, inodeCounts, nowNS)
}

func releaseInodes(ctx context.Context, q *sqlcgen.Queries, inodeCounts map[int64]int64, nowNS int64) ([]string, error) {
	ids, deltas := sortedInt64MapEntries(inodeCounts)
	if len(ids) == 0 {
		return nil, nil
	}
	deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
		Ids:    ids,
		Deltas: deltas,
	})
	if err != nil {
		return nil, err
	}
	if len(deleted) == 0 {
		return nil, nil
	}

	dirRootCounts := make(map[int64]int64)
	objKeyCounts := make(map[string]int64)
	for _, row := range deleted {
		if row.DirRootID.Valid && row.DirRootID.Int64 > 0 {
			dirRootCounts[row.DirRootID.Int64]++
		}
		for _, k := range normalizeKeySet(row.ObjectKeys) {
			if k != "" {
				objKeyCounts[k]++
			}
		}
	}

	if len(dirRootCounts) > 0 {
		if err := releaseDirSubtrees(ctx, q, dirRootCounts); err != nil {
			return nil, err
		}
	}
	if len(objKeyCounts) > 0 {
		return releaseObjectRefs(ctx, q, objKeyCounts, nowNS)
	}
	return nil, nil
}

func releaseDirSubtrees(ctx context.Context, q *sqlcgen.Queries, dirRootCounts map[int64]int64) error {
	curCounts := dirRootCounts
	for len(curCounts) > 0 {
		ids, deltas := sortedInt64MapEntries(curCounts)
		if len(ids) == 0 {
			break
		}
		deleted, err := q.DecDirNodeRefs(ctx, sqlcgen.DecDirNodeRefsParams{
			Ids:    ids,
			Deltas: deltas,
		})
		if err != nil {
			return err
		}

		nextCounts := make(map[int64]int64)
		for _, row := range deleted {
			if row.Level > 0 {
				for _, childID := range row.Children {
					if childID > 0 {
						nextCounts[childID]++
					}
				}
			}
		}
		curCounts = nextCounts
	}
	return nil
}

func releaseObjectRefs(ctx context.Context, q *sqlcgen.Queries, keyCounts map[string]int64, nowNS int64) ([]string, error) {
	keys, deltas := sortedStringMapEntries(keyCounts)
	if len(keys) == 0 {
		return nil, nil
	}
	zeroed, err := q.DecObjectRefs(ctx, sqlcgen.DecObjectRefsParams{
		ObjectKeys: keys,
		Deltas:     deltas,
	})
	if err != nil {
		return nil, err
	}
	if len(zeroed) > 0 {
		if err := q.InsertPendingObjectDeletes(ctx, sqlcgen.InsertPendingObjectDeletesParams{
			CreatedAtNs: nowNS,
			ObjectKeys:  zeroed,
		}); err != nil {
			return nil, err
		}
	}
	return zeroed, nil
}

func applyObjectRefDeltas(ctx context.Context, q *sqlcgen.Queries, netDeltas map[string]int64, nowNS int64) ([]string, error) {
	if len(netDeltas) == 0 {
		return nil, nil
	}

	keys := make([]string, 0, len(netDeltas))
	for k, d := range netDeltas {
		if k != "" && d != 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	slices.Sort(keys)

	var zeroedAll []string
	i := 0
	for i < len(keys) {
		positive := netDeltas[keys[i]] > 0
		j := i + 1
		for j < len(keys) && (netDeltas[keys[j]] > 0) == positive {
			j++
		}
		runKeys := keys[i:j]
		runDeltas := make([]int64, len(runKeys))
		if positive {
			for idx, k := range runKeys {
				runDeltas[idx] = netDeltas[k]
			}
			if err := q.IncObjectRefs(ctx, sqlcgen.IncObjectRefsParams{
				ObjectKeys: runKeys,
				Deltas:     runDeltas,
			}); err != nil {
				return nil, err
			}
		} else {
			for idx, k := range runKeys {
				runDeltas[idx] = -netDeltas[k]
			}
			zeroed, err := q.DecObjectRefs(ctx, sqlcgen.DecObjectRefsParams{
				ObjectKeys: runKeys,
				Deltas:     runDeltas,
			})
			if err != nil {
				return nil, err
			}
			zeroedAll = append(zeroedAll, zeroed...)
		}
		i = j
	}

	if len(zeroedAll) > 0 {
		slices.Sort(zeroedAll)
		zeroedAll = slices.Compact(zeroedAll)
		if err := q.InsertPendingObjectDeletes(ctx, sqlcgen.InsertPendingObjectDeletesParams{
			CreatedAtNs: nowNS,
			ObjectKeys:  zeroedAll,
		}); err != nil {
			return nil, err
		}
	}
	return zeroedAll, nil
}

func sweepPendingObjects(ctx context.Context, db *pgxpool.Pool, objects objectstore.Store, keys []string, includeAllPending bool) {
	if db == nil || objects == nil {
		return
	}
	if ctx == nil || ctx.Err() != nil {
		return
	}
	q := sqlcgen.New(db)
	attempted := make(map[string]struct{}, len(keys))

	sweepKey := func(k string) {
		if k == "" {
			return
		}
		if _, seen := attempted[k]; seen {
			return
		}
		attempted[k] = struct{}{}
		err := objects.Delete(ctx, objectstore.ObjectKey(k))
		if err != nil && !errors.Is(err, objectstore.ErrNotFound) {
			return
		}
		_ = q.DeletePendingObjectDelete(ctx, k)
	}

	for _, k := range keys {
		if ctx.Err() != nil {
			return
		}
		sweepKey(k)
	}

	if !includeAllPending {
		return
	}

	for {
		if ctx.Err() != nil {
			return
		}
		rows, err := q.ListPendingObjectDeletes(ctx, pendingSweepBatchSize)
		if err != nil || len(rows) == 0 {
			return
		}
		progressed := false
		for _, row := range rows {
			if ctx.Err() != nil {
				return
			}
			if _, seen := attempted[row.ObjectKey]; seen {
				continue
			}
			progressed = true
			sweepKey(row.ObjectKey)
		}
		if !progressed || len(rows) < pendingSweepBatchSize {
			return
		}
	}
}

func cleanupPutObjects(objects objectstore.Store, extents []objectstore.Extent) {
	if objects == nil || len(extents) == 0 {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), objectCleanupTimeout)
	defer cancel()
	seen := make(map[objectstore.ObjectKey]struct{}, len(extents))
	for _, ext := range extents {
		if ext.Key == "" {
			continue
		}
		if _, ok := seen[ext.Key]; ok {
			continue
		}
		seen[ext.Key] = struct{}{}
		_ = objects.Delete(cleanupCtx, ext.Key)
	}
}
