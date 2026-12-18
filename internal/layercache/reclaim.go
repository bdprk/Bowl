package layercache

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/layercache/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

const (
	pendingSweepBatchSize = 256
	objectCleanupTimeout  = 10 * time.Second
)

func (s *pgStore) Delete(ctx context.Context, layerID layer.LayerID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := layer.ValidateLayerID(layerID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	var deleted bool

	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetEntryForUpdate(ctx, string(layerID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return err
		}
		entry, err := entryFromRow(row)
		if err != nil {
			return err
		}

		if _, err := q.DeleteEntry(ctx, string(layerID)); err != nil {
			return err
		}
		deleted = true

		keys := entryObjectKeys(entry.RawMetaExtents, entry.Ext4MetaExtents)
		if len(keys) == 0 {
			return nil
		}
		deltas := make([]int64, len(keys))
		for i := range deltas {
			deltas[i] = 1
		}
		zeroed, err := q.DecObjectRefs(ctx, sqlcgen.DecObjectRefsParams{
			ObjectKeys: keys,
			Deltas:     deltas,
		})
		if err != nil {
			return err
		}
		if len(zeroed) > 0 {
			if err := q.InsertPendingObjectDeletes(ctx, sqlcgen.InsertPendingObjectDeletesParams{
				CreatedAtNs: nowNS,
				ObjectKeys:  zeroed,
			}); err != nil {
				return err
			}
			zeroedKeys = zeroed
		}
		return nil
	}); err != nil {
		return err
	}

	if deleted {
		sweepPendingObjects(ctx, s.db, s.objects, zeroedKeys, true)
	}
	return nil
}

func entryObjectKeys(extentGroups ...[]objectstore.Extent) []string {
	var keys []string
	for _, group := range extentGroups {
		for _, ext := range group {
			if ext.Key != "" {
				keys = append(keys, string(ext.Key))
			}
		}
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func incObjectRefsForKeys(ctx context.Context, q *sqlcgen.Queries, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	deltas := make([]int64, len(keys))
	for i := range deltas {
		deltas[i] = 1
	}
	return q.IncObjectRefs(ctx, sqlcgen.IncObjectRefsParams{
		ObjectKeys: keys,
		Deltas:     deltas,
	})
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

	sweepBatch := func(batch []string) {
		var done []string
		for _, k := range batch {
			if ctx.Err() != nil {
				break
			}
			if k == "" {
				continue
			}
			if _, seen := attempted[k]; seen {
				continue
			}
			attempted[k] = struct{}{}
			err := objects.Delete(ctx, objectstore.ObjectKey(k))
			if err != nil && !errors.Is(err, objectstore.ErrNotFound) {
				continue
			}
			done = append(done, k)
		}
		if len(done) > 0 {
			_ = q.DeletePendingObjectDeletes(ctx, done)
		}
	}

	if len(keys) > 0 {
		sweepBatch(keys)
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
		var next []string
		for _, row := range rows {
			if _, seen := attempted[row.ObjectKey]; seen {
				continue
			}
			next = append(next, row.ObjectKey)
		}
		if len(next) == 0 {
			return
		}
		sweepBatch(next)
		if len(rows) < pendingSweepBatchSize {
			return
		}
	}
}

func cleanupPutObjects(objects objectstore.Store, extentGroups ...[]objectstore.Extent) {
	if objects == nil {
		return
	}
	keys := entryObjectKeys(extentGroups...)
	if len(keys) == 0 {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), objectCleanupTimeout)
	defer cancel()
	for _, k := range keys {
		_ = objects.Delete(cleanupCtx, objectstore.ObjectKey(k))
	}
}

func nsToTime(ns int64) time.Time {
	return time.Unix(0, ns).UTC()
}
