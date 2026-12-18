package volume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/task"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const reclaimCleanupTimeout = 30 * time.Second

type buildLayerCachePayload struct {
	VolumeID      string        `json:"volume_id,omitempty"`
	CommitID      string        `json:"commit_id,omitempty"`
	LayerID       layer.LayerID `json:"layer_id"`
	ParentLayerID layer.LayerID `json:"parent_layer_id,omitempty"`
	DiskSizeBytes int64         `json:"disk_size_bytes"`
}

type buildLayerCacheResult struct {
	Skipped                 bool                `json:"skipped,omitempty"`
	Reason                  string              `json:"reason,omitempty"`
	LayerID                 layer.LayerID       `json:"layer_id,omitempty"`
	Mode                    layerCacheBuildMode `json:"mode,omitempty"`
	InodeCount              int64               `json:"inode_count,omitempty"`
	Ext4DiskSizeBytes       int64               `json:"ext4_disk_size_bytes,omitempty"`
	RawMetaBytes            int64               `json:"raw_meta_bytes,omitempty"`
	RawMetaCompressedBytes  int64               `json:"raw_meta_compressed_bytes,omitempty"`
	Ext4MetaBytes           int64               `json:"ext4_meta_bytes,omitempty"`
	Ext4MetaCompressedBytes int64               `json:"ext4_meta_compressed_bytes,omitempty"`
}

type reclaimLayerPayload struct {
	LayerID layer.LayerID `json:"layer_id"`
}

type reclaimTarget struct {
	layerID     layer.LayerID
	cacheTaskID task.TaskID
}

func reclaimTargetsFromVolumeLayers(rows []sqlcgen.ListVolumeLayersForReclaimRow) []reclaimTarget {
	out := make([]reclaimTarget, 0, len(rows))
	for _, r := range rows {
		if r.LayerID == "" {
			continue
		}
		out = append(out, reclaimTarget{
			layerID:     layer.LayerID(r.LayerID),
			cacheTaskID: task.TaskID(r.CacheTaskID),
		})
	}
	return out
}

func reclaimTargetsFromDeletedCommits(rows []sqlcgen.DeleteUnreachableCommitsRow) []reclaimTarget {
	out := make([]reclaimTarget, 0, len(rows))
	for _, r := range rows {
		if r.LayerID == "" {
			continue
		}
		out = append(out, reclaimTarget{
			layerID:     layer.LayerID(r.LayerID),
			cacheTaskID: task.TaskID(r.CacheTaskID),
		})
	}
	return out
}

func reclaimTargetsFromLayerIDs(layerIDs []string) []reclaimTarget {
	out := make([]reclaimTarget, 0, len(layerIDs))
	for _, id := range layerIDs {
		if id == "" {
			continue
		}
		out = append(out, reclaimTarget{layerID: layer.LayerID(id)})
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
	dependsOnTaskID task.TaskID,
) (task.Task, error) {
	payloadBytes, err := json.Marshal(buildLayerCachePayload{
		VolumeID:      string(volID),
		CommitID:      string(commitID),
		LayerID:       layerID,
		ParentLayerID: parentLayerID,
		DiskSizeBytes: diskSizeBytes,
	})
	if err != nil {
		return task.Task{}, fmt.Errorf("volume: marshal build_layer_cache payload: %w", err)
	}

	req := task.EnqueueRequest{
		Module:    TaskModule,
		Kind:      TaskKindBuildLayerCache,
		DedupeKey: "volume:layercache:" + string(layerID),
		Payload:   payloadBytes,
	}
	if dependsOnTaskID != "" {
		req.DependsOnTaskID = dependsOnTaskID
		req.DependsOnMode = task.DependsOnSuccess
	}
	t, err := s.tasks.EnqueueTx(ctx, tx, req)
	if err != nil {
		return task.Task{}, mapTaskErr(err)
	}
	return t, nil
}

func (s *pgStore) enqueueReclaimTask(
	ctx context.Context,
	tx pgx.Tx,
	layerID layer.LayerID,
	dependsOnTaskID task.TaskID,
) (task.Task, error) {
	payloadBytes, err := json.Marshal(reclaimLayerPayload{LayerID: layerID})
	if err != nil {
		return task.Task{}, fmt.Errorf("volume: marshal reclaim_layer payload: %w", err)
	}

	req := task.EnqueueRequest{
		Module:    TaskModule,
		Kind:      TaskKindReclaimLayer,
		DedupeKey: "volume:reclaim:" + string(layerID),
		Payload:   payloadBytes,
	}
	if dependsOnTaskID != "" {
		req.DependsOnTaskID = dependsOnTaskID
		req.DependsOnMode = task.DependsOnTerminal
	}

	var t task.Task
	if tx != nil {
		t, err = s.tasks.EnqueueTx(ctx, tx, req)
	} else {
		t, err = s.tasks.Enqueue(ctx, req)
	}
	if err != nil {
		return task.Task{}, mapTaskErr(err)
	}
	return t, nil
}

func (s *pgStore) scheduleReclaimTx(ctx context.Context, tx pgx.Tx, targets []reclaimTarget) error {
	if len(targets) == 0 {
		return nil
	}

	cacheTaskIDs := make([]task.TaskID, 0, len(targets))
	for _, t := range targets {
		if t.cacheTaskID != "" {
			cacheTaskIDs = append(cacheTaskIDs, t.cacheTaskID)
		}
	}

	var statuses map[task.TaskID]task.Status
	if len(cacheTaskIDs) > 0 {
		var err error
		statuses, err = s.tasks.CancelPendingTx(ctx, tx, cacheTaskIDs, "commit_deleted")
		if err != nil {
			return mapTaskErr(err)
		}
	}

	for _, t := range targets {
		if t.layerID == "" {
			continue
		}
		var dep task.TaskID
		if t.cacheTaskID != "" && statuses[t.cacheTaskID] == task.StatusProcessing {
			dep = t.cacheTaskID
		}
		if _, err := s.enqueueReclaimTask(ctx, tx, t.layerID, dep); err != nil {
			return err
		}
	}
	return nil
}

func (s *pgStore) enqueueStandaloneReclaim(layerID layer.LayerID) {
	if layerID == "" {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), reclaimCleanupTimeout)
	defer cancel()
	if _, err := s.enqueueReclaimTask(cleanupCtx, nil, layerID, ""); err != nil {
		_ = s.layers.Delete(cleanupCtx, layerID)
	}
}

func RegisterTaskHandlers(runner *task.Runner, store Store) error {
	if runner == nil {
		return fmt.Errorf("%w: runner must not be nil", ErrInvalidInput)
	}
	pg, ok := store.(*pgStore)
	if !ok || pg == nil {
		return fmt.Errorf("%w: store must not be nil", ErrInvalidInput)
	}
	if err := registerBuildLayerCacheHandler(runner, pg); err != nil {
		return err
	}
	return registerReclaimHandler(runner, store)
}

func registerBuildLayerCacheHandler(runner *task.Runner, pg *pgStore) error {
	return runner.RegisterHandler(TaskModule, TaskKindBuildLayerCache, task.Handler{
		Run: func(ctx context.Context, t task.Task) (json.RawMessage, error) {
			var payload buildLayerCachePayload
			if err := json.Unmarshal(t.Payload, &payload); err != nil {
				return nil, task.Permanent(fmt.Errorf("%w: decode build_layer_cache payload: %w", ErrInvalidInput, err))
			}
			if err := layer.ValidateLayerID(payload.LayerID); err != nil {
				return nil, task.Permanent(fmt.Errorf("%w: %w", ErrInvalidInput, err))
			}
			if payload.ParentLayerID != "" {
				if err := layer.ValidateLayerID(payload.ParentLayerID); err != nil {
					return nil, task.Permanent(fmt.Errorf("%w: %w", ErrInvalidInput, err))
				}
			}
			if payload.DiskSizeBytes < 0 {
				return nil, task.Permanent(fmt.Errorf("%w: negative disk_size_bytes %d", ErrInvalidInput, payload.DiskSizeBytes))
			}

			entry, stats, err := pg.buildLayerCache(ctx, layerCacheBuildRequest{
				LayerID:       payload.LayerID,
				ParentLayerID: payload.ParentLayerID,
				DiskSizeBytes: payload.DiskSizeBytes,
			})
			if err != nil {
				if errors.Is(err, layer.ErrNotFound) {
					_ = pg.deleteLayerCache(ctx, payload.LayerID)
					return marshalBuildCacheResult(buildLayerCacheResult{
						Skipped: true,
						Reason:  "layer_deleted",
						LayerID: payload.LayerID,
					})
				}
				if errors.Is(err, layer.ErrNotSealed) || errors.Is(err, ErrInvalidInput) || errors.Is(err, layer.ErrInvalidInput) {
					return nil, task.Permanent(err)
				}
				return nil, err
			}

			if payload.VolumeID != "" && payload.CommitID != "" {
				if err := pg.MarkCommitReady(ctx, VolumeID(payload.VolumeID), CommitID(payload.CommitID)); err != nil && !errors.Is(err, ErrNotFound) {
					return nil, err
				}
			}

			return marshalBuildCacheResult(buildLayerCacheResult{
				LayerID:                 entry.LayerID,
				Mode:                    stats.Mode,
				InodeCount:              stats.InodeCount,
				Ext4DiskSizeBytes:       stats.Ext4DiskSizeBytes,
				RawMetaBytes:            stats.RawMetaBytes,
				RawMetaCompressedBytes:  stats.RawMetaCompressedBytes,
				Ext4MetaBytes:           stats.Ext4MetaBytes,
				Ext4MetaCompressedBytes: stats.Ext4MetaCompressedBytes,
			})
		},
		OnTerminalFailure: func(ctx context.Context, t task.Task, runErr error) error {
			var payload buildLayerCachePayload
			if err := json.Unmarshal(t.Payload, &payload); err != nil {
				return nil
			}
			if payload.VolumeID == "" || payload.CommitID == "" {
				return nil
			}
			reason := t.LastError
			if runErr != nil {
				reason = runErr.Error()
			}
			if err := pg.MarkCommitFailed(ctx, VolumeID(payload.VolumeID), CommitID(payload.CommitID), reason); err != nil && !errors.Is(err, ErrNotFound) {
				return err
			}
			return nil
		},
	})
}

func registerReclaimHandler(runner *task.Runner, store Store) error {
	if runner == nil {
		return fmt.Errorf("%w: runner must not be nil", ErrInvalidInput)
	}
	pg, ok := store.(*pgStore)
	if !ok || pg == nil {
		return fmt.Errorf("%w: store must not be nil", ErrInvalidInput)
	}
	return runner.RegisterHandler(TaskModule, TaskKindReclaimLayer, task.Handler{
		Run: func(ctx context.Context, t task.Task) (json.RawMessage, error) {
			var payload reclaimLayerPayload
			if err := json.Unmarshal(t.Payload, &payload); err != nil {
				return nil, task.Permanent(fmt.Errorf("%w: decode reclaim_layer payload: %w", ErrInvalidInput, err))
			}
			if err := layer.ValidateLayerID(payload.LayerID); err != nil {
				return nil, task.Permanent(fmt.Errorf("%w: invalid layer_id: %w", ErrInvalidInput, err))
			}
			if err := pg.deleteLayerCache(ctx, payload.LayerID); err != nil {
				return nil, err
			}
			if err := pg.layers.Delete(ctx, payload.LayerID); err != nil && !errors.Is(err, layer.ErrNotFound) {
				return nil, err
			}
			return json.RawMessage(`{"reclaimed":true}`), nil
		},
	})
}

func marshalBuildCacheResult(res buildLayerCacheResult) (json.RawMessage, error) {
	raw, err := json.Marshal(res)
	if err != nil {
		return nil, fmt.Errorf("volume: marshal build_layer_cache result: %w", err)
	}
	return json.RawMessage(raw), nil
}
