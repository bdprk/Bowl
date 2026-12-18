package oci

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/oci/metadata/sqlcgen"
)

func (s *pgStore) Remove(ctx context.Context, refOrDigest string, opts RemoveOptions) (RemoveResult, error) {
	if ctx == nil {
		return RemoveResult{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return RemoveResult{}, err
	}
	if ValidateDigest(refOrDigest) == nil {
		return s.removeByDigest(ctx, refOrDigest, opts.Force)
	}
	return s.removeByReference(ctx, refOrDigest, opts.Platform)
}

func (s *pgStore) removeByDigest(ctx context.Context, digest string, force bool) (RemoveResult, error) {
	var untagged []string
	var detached []layer.LayerID

	s.refMu.Lock()
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetImage(ctx, digest); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		tags, err := q.ListTagsByImage(ctx, digest)
		if err != nil {
			return err
		}
		if len(tags) > 1 && !force {
			return ErrImageInUse
		}
		untagged = make([]string, 0, len(tags))
		for _, t := range tags {
			untagged = append(untagged, t.Ref)
		}
		if len(tags) > 0 {
			if _, err := q.DeleteTagsByImage(ctx, digest); err != nil {
				return err
			}
		}
		layers, err := s.deleteImageAndCascadeTx(ctx, q, digest)
		if err != nil {
			return err
		}
		detached = layers
		return nil
	})
	s.refMu.Unlock()
	if err != nil {
		return RemoveResult{}, err
	}

	deletedLayers, delErr := s.deleteDetachedLayers(ctx, detached)
	return RemoveResult{
		Digest:          digest,
		Untagged:        untagged,
		Deleted:         true,
		DeletedLayerIDs: deletedLayers,
	}, delErr
}

func (s *pgStore) removeByReference(ctx context.Context, ref string, platform Platform) (RemoveResult, error) {
	parsed, err := ParseReference(ref, s.insecure)
	if err != nil {
		return RemoveResult{}, err
	}
	normPlatform, err := NormalizePlatform(platform, s.defaultPlatform)
	if err != nil {
		return RemoveResult{}, err
	}

	var digest string
	var untagged []string
	var deleted bool
	var detached []layer.LayerID

	s.refMu.Lock()
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		tagRow, err := q.GetTag(ctx, sqlcgen.GetTagParams{
			Ref:     parsed.Canonical,
			Os:      normPlatform.OS,
			Arch:    normPlatform.Architecture,
			Variant: normPlatform.Variant,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if _, err := q.DeleteTag(ctx, sqlcgen.DeleteTagParams{
			Ref:     parsed.Canonical,
			Os:      normPlatform.OS,
			Arch:    normPlatform.Architecture,
			Variant: normPlatform.Variant,
		}); err != nil {
			return err
		}
		digest = tagRow.ImageDigest
		untagged = []string{parsed.Canonical}

		remaining, err := q.CountTagsByImage(ctx, digest)
		if err != nil {
			return err
		}
		if remaining > 0 {
			return nil
		}
		layers, err := s.deleteImageAndCascadeTx(ctx, q, digest)
		if err != nil {
			return err
		}
		deleted = true
		detached = layers
		return nil
	})
	s.refMu.Unlock()
	if err != nil {
		return RemoveResult{}, err
	}

	deletedLayers, delErr := s.deleteDetachedLayers(ctx, detached)
	return RemoveResult{
		Digest:          digest,
		Untagged:        untagged,
		Deleted:         deleted,
		DeletedLayerIDs: deletedLayers,
	}, delErr
}

func (s *pgStore) Prune(ctx context.Context) (PruneResult, error) {
	if ctx == nil {
		return PruneResult{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return PruneResult{}, err
	}

	var deletedImages int64
	var detached []layer.LayerID

	s.refMu.Lock()
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		digests, err := q.ListDanglingImages(ctx)
		if err != nil {
			return err
		}
		for _, digest := range digests {
			if s.pinnedImages[digest] > 0 {
				continue
			}
			layers, err := s.deleteImageAndCascadeTx(ctx, q, digest)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					continue
				}
				return err
			}
			deletedImages++
			detached = append(detached, layers...)
		}
		return nil
	})
	s.refMu.Unlock()
	if err != nil {
		return PruneResult{}, err
	}

	deletedLayers, delErr := s.deleteDetachedLayers(ctx, detached)
	return PruneResult{
		DeletedImages:   deletedImages,
		DeletedLayerIDs: deletedLayers,
	}, delErr
}

func (s *pgStore) deleteImageAndCascadeTx(
	ctx context.Context,
	q *sqlcgen.Queries,
	digest string,
) ([]layer.LayerID, error) {
	topChainID, err := q.DeleteImage(ctx, digest)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return s.decrementAndReapChainTx(ctx, q, topChainID)
}

func (s *pgStore) decrementAndReapChainTx(
	ctx context.Context,
	q *sqlcgen.Queries,
	chainID string,
) ([]layer.LayerID, error) {
	var detached []layer.LayerID
	nowNS := s.nowNS()
	cur := chainID
	for cur != "" {
		row, err := q.DecChainLayerRef(ctx, cur)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				break
			}
			return nil, err
		}
		if row.RefCount > 0 {
			break
		}
		if s.pinnedChains[cur] > 0 {
			s.reclaimPending[cur] = struct{}{}
			break
		}
		deletedRow, err := q.DeleteChainLayerIfZeroRef(ctx, cur)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				break
			}
			return nil, err
		}
		lid := layer.LayerID(deletedRow.LayerID)
		if lid != "" {
			if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{
				LayerID:     string(lid),
				CreatedAtNs: nowNS,
			}); err != nil {
				return nil, err
			}
			detached = append(detached, lid)
		}
		if !deletedRow.ParentChainID.Valid || deletedRow.ParentChainID.String == "" {
			break
		}
		cur = deletedRow.ParentChainID.String
	}
	return detached, nil
}

func (s *pgStore) reapZeroRefChainsTx(
	ctx context.Context,
	q *sqlcgen.Queries,
	chainIDs []string,
) ([]layer.LayerID, error) {
	var detached []layer.LayerID
	nowNS := s.nowNS()
	for _, cid := range chainIDs {
		if cid == "" {
			continue
		}
		if s.pinnedChains[cid] > 0 {
			s.reclaimPending[cid] = struct{}{}
			continue
		}
		deletedRow, err := q.DeleteChainLayerIfZeroRef(ctx, cid)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			return nil, err
		}
		lid := layer.LayerID(deletedRow.LayerID)
		if lid != "" {
			if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{
				LayerID:     string(lid),
				CreatedAtNs: nowNS,
			}); err != nil {
				return nil, err
			}
			detached = append(detached, lid)
		}
		if deletedRow.ParentChainID.Valid && deletedRow.ParentChainID.String != "" {
			parentDetached, err := s.decrementAndReapChainTx(ctx, q, deletedRow.ParentChainID.String)
			if err != nil {
				return nil, err
			}
			detached = append(detached, parentDetached...)
		}
	}
	return detached, nil
}

func (s *pgStore) releaseUnpinnedChains(pinned []string, pullSucceeded bool) {
	if len(pinned) == 0 {
		return
	}
	var toReap []string
	s.refMu.Lock()
	for i := len(pinned) - 1; i >= 0; i-- {
		cid := pinned[i]
		if cid == "" {
			continue
		}
		if n := s.pinnedChains[cid]; n <= 1 {
			delete(s.pinnedChains, cid)
			_, pending := s.reclaimPending[cid]
			if pending {
				delete(s.reclaimPending, cid)
			}
			if pending || !pullSucceeded {
				toReap = append(toReap, cid)
			}
		} else {
			s.pinnedChains[cid] = n - 1
			if !pullSucceeded {
				s.reclaimPending[cid] = struct{}{}
			}
		}
	}
	if len(toReap) == 0 {
		s.refMu.Unlock()
		return
	}
	bgCtx := context.Background()
	var detached []layer.LayerID
	err := s.withWriteTx(bgCtx, func(q *sqlcgen.Queries) error {
		var txErr error
		detached, txErr = s.reapZeroRefChainsTx(bgCtx, q, toReap)
		return txErr
	})
	s.refMu.Unlock()
	if err != nil || len(detached) == 0 {
		return
	}
	_, _ = s.deleteDetachedLayers(bgCtx, detached)
}

func (s *pgStore) recoverOnStartup(ctx context.Context) error {
	var detached []layer.LayerID
	s.refMu.Lock()
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		zeroRef, err := q.ListZeroRefChainLayers(ctx)
		if err != nil {
			return err
		}
		if len(zeroRef) > 0 {
			if _, err := s.reapZeroRefChainsTx(ctx, q, zeroRef); err != nil {
				return err
			}
		}
		inflight, err := q.ListAllInflightLayers(ctx)
		if err != nil {
			return err
		}
		detached = make([]layer.LayerID, 0, len(inflight))
		for _, raw := range inflight {
			if raw != "" {
				detached = append(detached, layer.LayerID(raw))
			}
		}
		return nil
	})
	s.refMu.Unlock()
	if err != nil {
		return err
	}
	_, err = s.deleteDetachedLayers(ctx, detached)
	return err
}

func (s *pgStore) deleteDetachedLayers(ctx context.Context, layerIDs []layer.LayerID) ([]layer.LayerID, error) {
	if len(layerIDs) == 0 {
		return []layer.LayerID{}, nil
	}
	seen := make(map[layer.LayerID]struct{}, len(layerIDs))
	deleted := make([]layer.LayerID, 0, len(layerIDs))
	for _, lid := range layerIDs {
		if lid == "" {
			continue
		}
		if _, ok := seen[lid]; ok {
			continue
		}
		seen[lid] = struct{}{}
		if err := s.layers.Delete(ctx, lid); err != nil && !errors.Is(err, layer.ErrNotFound) {
			return deleted, err
		}
		if err := s.queries.DeleteInflightLayer(context.Background(), string(lid)); err != nil {
			return deleted, err
		}
		deleted = append(deleted, lid)
	}
	return deleted, nil
}
