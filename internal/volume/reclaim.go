package volume

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const reclaimCleanupTimeout = 30 * time.Second

func reclaimTargetsFromVolumeLayers(rows []sqlcgen.ListVolumeLayersForReclaimRow) []ReclaimTarget {
	out := make([]ReclaimTarget, 0, len(rows))
	for _, r := range rows {
		if r.LayerID == "" {
			continue
		}
		out = append(out, ReclaimTarget{
			LayerID:     layer.LayerID(r.LayerID),
			CacheTaskID: r.CacheTaskID,
		})
	}
	return out
}

func reclaimTargetsFromDeletedCommits(rows []sqlcgen.DeleteUnreachableCommitsRow) []ReclaimTarget {
	out := make([]ReclaimTarget, 0, len(rows))
	for _, r := range rows {
		if r.LayerID == "" {
			continue
		}
		out = append(out, ReclaimTarget{
			LayerID:     layer.LayerID(r.LayerID),
			CacheTaskID: r.CacheTaskID,
		})
	}
	return out
}

func reclaimTargetsFromLayerIDs(layerIDs []string) []ReclaimTarget {
	out := make([]ReclaimTarget, 0, len(layerIDs))
	for _, id := range layerIDs {
		if id == "" {
			continue
		}
		out = append(out, ReclaimTarget{LayerID: layer.LayerID(id)})
	}
	return out
}

func (s *pgStore) enqueueBuildCacheTx(
	ctx context.Context,
	tx pgx.Tx,
	volID VolumeID,
	commitID CommitID,
	layerID layer.LayerID,
	parentLayerID layer.LayerID,
	diskSizeBytes int64,
	dependsOnTaskID string,
) (string, error) {
	if s.outbox == nil {
		return "", nil
	}
	return s.outbox.OnCommitCreatedTx(ctx, tx, CommitCacheSpec{
		VolumeID:          volID,
		CommitID:          commitID,
		LayerID:           layerID,
		ParentLayerID:     parentLayerID,
		DiskSizeBytes:     diskSizeBytes,
		ParentCacheTaskID: dependsOnTaskID,
	})
}

func (s *pgStore) scheduleReclaimTx(ctx context.Context, tx pgx.Tx, targets []ReclaimTarget) error {
	if len(targets) == 0 || s.outbox == nil {
		return nil
	}
	return s.outbox.OnLayersUnreferencedTx(ctx, tx, targets)
}

func (s *pgStore) enqueueStandaloneReclaim(layerID layer.LayerID) {
	if layerID == "" {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), reclaimCleanupTimeout)
	defer cancel()
	if s.outbox != nil {
		s.outbox.OnLayerOrphaned(cleanupCtx, layerID)
		return
	}
	_ = s.layers.Delete(cleanupCtx, layerID)
}

func (s *pgStore) ReclaimLayer(ctx context.Context, layerID layer.LayerID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := layer.ValidateLayerID(layerID); err != nil {
		return fmt.Errorf("%w: invalid layer_id: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.deleteLayerCache(ctx, layerID); err != nil {
		return err
	}
	if err := s.layers.Delete(ctx, layerID); err != nil && !errors.Is(err, layer.ErrNotFound) {
		return err
	}
	return nil
}
