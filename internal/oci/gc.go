package oci

import (
	"context"
	"errors"
	"hash/fnv"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/oci/metadata/sqlcgen"
)

const (
	gcLockName      = "bowl:oci:gc"
	advisoryLockSQL = `SELECT pg_advisory_xact_lock($1)`
)

func gcLockID() int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(gcLockName))
	return int64(h.Sum64())
}

func (s *pgStore) GC(ctx context.Context) (GCResult, error) {
	if ctx == nil {
		return GCResult{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return GCResult{}, err
	}

	s.gcMu.Lock()
	defer s.gcMu.Unlock()

	var deletedImages []string
	var orphanLayerIDs []string
	var staleInflightLayerIDs []string

	tx, err := s.db.Begin(ctx)
	if err != nil {
		return GCResult{}, err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	if _, err := tx.Exec(ctx, advisoryLockSQL, gcLockID()); err != nil {
		return GCResult{}, err
	}

	s.gcOpMu.Lock()
	txErr := func() error {
		defer s.gcOpMu.Unlock()

		pinnedImages, pinnedChains, activeLayers := s.snapshotPins()
		cutoffNS := s.nowNS() - s.inflightTTL.Nanoseconds()
		q := sqlcgen.New(tx)

		var err error
		deletedImages, err = q.DeleteUnreferencedImages(ctx, pinnedImages)
		if err != nil {
			return err
		}

		orphanLayerIDs, err = q.DeleteOrphanChainLayers(ctx, pinnedChains)
		if err != nil {
			return err
		}

		staleInflightLayerIDs, err = q.DeleteStaleInflightLayers(ctx, sqlcgen.DeleteStaleInflightLayersParams{
			ActiveLayerIds: activeLayers,
			OwnerID:        s.instanceID,
			CutoffNs:       cutoffNS,
		})
		if err != nil {
			return err
		}

		return tx.Commit(ctx)
	}()
	if txErr != nil {
		return GCResult{}, txErr
	}

	seen := make(map[layer.LayerID]struct{}, len(orphanLayerIDs)+len(staleInflightLayerIDs))
	toDelete := make([]layer.LayerID, 0, len(orphanLayerIDs)+len(staleInflightLayerIDs))
	for _, raw := range orphanLayerIDs {
		lid := layer.LayerID(raw)
		if lid == "" {
			continue
		}
		if _, ok := seen[lid]; !ok {
			seen[lid] = struct{}{}
			toDelete = append(toDelete, lid)
		}
	}
	for _, raw := range staleInflightLayerIDs {
		lid := layer.LayerID(raw)
		if lid == "" {
			continue
		}
		if _, ok := seen[lid]; !ok {
			seen[lid] = struct{}{}
			toDelete = append(toDelete, lid)
		}
	}

	res := GCResult{
		DeletedImages:         int64(len(deletedImages)),
		DeletedChainLayers:    int64(len(orphanLayerIDs)),
		DeletedInflightLayers: int64(len(staleInflightLayerIDs)),
		DeletedLayerIDs:       make([]layer.LayerID, 0, len(toDelete)),
	}

	for _, lid := range toDelete {
		if err := s.layers.Delete(ctx, lid); err != nil && !errors.Is(err, layer.ErrNotFound) {
			return res, err
		}
		res.DeletedLayerIDs = append(res.DeletedLayerIDs, lid)
	}

	return res, nil
}
