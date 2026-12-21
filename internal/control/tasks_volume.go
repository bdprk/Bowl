package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/control/task"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/volume"
)

const (
	VolumeTaskModule              = "volume"
	VolumeTaskKindBuildLayerCache = "build_layer_cache"
	VolumeTaskKindReclaimLayer    = "reclaim_layer"
)

type buildLayerCachePayload struct {
	VolumeID      string        `json:"volume_id,omitempty"`
	CommitID      string        `json:"commit_id,omitempty"`
	LayerID       layer.LayerID `json:"layer_id"`
	ParentLayerID layer.LayerID `json:"parent_layer_id,omitempty"`
	DiskSizeBytes int64         `json:"disk_size_bytes"`
	TraceID       string        `json:"trace_id,omitempty"`
}

type buildLayerCacheResult struct {
	Skipped                 bool                       `json:"skipped,omitempty"`
	Reason                  string                     `json:"reason,omitempty"`
	LayerID                 layer.LayerID              `json:"layer_id,omitempty"`
	Mode                    volume.LayerCacheBuildMode `json:"mode,omitempty"`
	InodeCount              int64                      `json:"inode_count,omitempty"`
	Ext4DiskSizeBytes       int64                      `json:"ext4_disk_size_bytes,omitempty"`
	RawMetaBytes            int64                      `json:"raw_meta_bytes,omitempty"`
	RawMetaCompressedBytes  int64                      `json:"raw_meta_compressed_bytes,omitempty"`
	Ext4MetaBytes           int64                      `json:"ext4_meta_bytes,omitempty"`
	Ext4MetaCompressedBytes int64                      `json:"ext4_meta_compressed_bytes,omitempty"`
}

type reclaimLayerPayload struct {
	LayerID layer.LayerID `json:"layer_id"`
	TraceID string        `json:"trace_id,omitempty"`
}

type volumeOutbox struct {
	tasks  task.Store
	sched  *Scheduler
	logger *slog.Logger
}

func (o *volumeOutbox) log() *slog.Logger {
	if o == nil || o.logger == nil {
		return obs.DiscardLogger()
	}
	return o.logger
}

func (o *volumeOutbox) OnCommitCreatedTx(ctx context.Context, tx pgx.Tx, spec volume.CommitCacheSpec) (string, error) {
	payloadBytes, err := json.Marshal(buildLayerCachePayload{
		VolumeID:      string(spec.VolumeID),
		CommitID:      string(spec.CommitID),
		LayerID:       spec.LayerID,
		ParentLayerID: spec.ParentLayerID,
		DiskSizeBytes: spec.DiskSizeBytes,
		TraceID:       obs.TraceIDFromContext(ctx),
	})
	if err != nil {
		return "", fmt.Errorf("control: marshal build_layer_cache payload: %w", err)
	}

	req := task.EnqueueRequest{
		Module:    VolumeTaskModule,
		Kind:      VolumeTaskKindBuildLayerCache,
		DedupeKey: "volume:layercache:" + string(spec.LayerID),
		Payload:   payloadBytes,
	}
	if spec.ParentCacheTaskID != "" {
		req.DependsOnTaskID = task.TaskID(spec.ParentCacheTaskID)
		req.DependsOnMode = task.DependsOnSuccess
	}
	t, err := o.tasks.EnqueueTx(ctx, tx, req)
	if err != nil {
		return "", mapTaskErrForVolume(err)
	}
	return string(t.ID), nil
}

func (o *volumeOutbox) OnLayersUnreferencedTx(ctx context.Context, tx pgx.Tx, targets []volume.ReclaimTarget) error {
	if len(targets) == 0 {
		return nil
	}

	cacheTaskIDs := make([]task.TaskID, 0, len(targets))
	for _, target := range targets {
		if target.CacheTaskID != "" {
			cacheTaskIDs = append(cacheTaskIDs, task.TaskID(target.CacheTaskID))
		}
	}

	var statuses map[task.TaskID]task.Status
	if len(cacheTaskIDs) > 0 {
		var err error
		statuses, err = o.tasks.CancelPendingTx(ctx, tx, cacheTaskIDs, "commit_deleted")
		if err != nil {
			return mapTaskErrForVolume(err)
		}
	}

	for _, target := range targets {
		if target.LayerID == "" {
			continue
		}
		var dep task.TaskID
		if target.CacheTaskID != "" && statuses[task.TaskID(target.CacheTaskID)] == task.StatusProcessing {
			dep = task.TaskID(target.CacheTaskID)
		}
		if _, err := o.enqueueReclaimTask(ctx, tx, target.LayerID, dep); err != nil {
			return err
		}
	}
	return nil
}

func (o *volumeOutbox) OnLayerOrphaned(ctx context.Context, layerID layer.LayerID) {
	if layerID == "" {
		return
	}
	if _, err := o.enqueueReclaimTask(ctx, nil, layerID, ""); err != nil {
		o.log().WarnContext(ctx, "volume.outbox_reclaim_enqueue_failed",
			"layer_id", string(layerID),
			"error", err,
		)
		if vols := o.sched.getVolumes(); vols != nil {
			if reclaimErr := vols.ReclaimLayer(ctx, layerID); reclaimErr != nil {
				o.log().WarnContext(ctx, "volume.outbox_reclaim_fallback_failed",
					"layer_id", string(layerID),
					"error", reclaimErr,
				)
			}
		}
	}
}

func (o *volumeOutbox) enqueueReclaimTask(
	ctx context.Context,
	tx pgx.Tx,
	layerID layer.LayerID,
	dependsOnTaskID task.TaskID,
) (task.Task, error) {
	payloadBytes, err := json.Marshal(reclaimLayerPayload{
		LayerID: layerID,
		TraceID: obs.TraceIDFromContext(ctx),
	})
	if err != nil {
		return task.Task{}, fmt.Errorf("control: marshal reclaim_layer payload: %w", err)
	}

	req := task.EnqueueRequest{
		Module:    VolumeTaskModule,
		Kind:      VolumeTaskKindReclaimLayer,
		DedupeKey: "volume:reclaim:" + string(layerID),
		Payload:   payloadBytes,
	}
	if dependsOnTaskID != "" {
		req.DependsOnTaskID = dependsOnTaskID
		req.DependsOnMode = task.DependsOnTerminal
	}

	var t task.Task
	if tx != nil {
		t, err = o.tasks.EnqueueTx(ctx, tx, req)
	} else {
		t, err = o.tasks.Enqueue(ctx, req)
	}
	if err != nil {
		return task.Task{}, mapTaskErrForVolume(err)
	}
	return t, nil
}

func mapTaskErrForVolume(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, task.ErrNotFound):
		return fmt.Errorf("%w: %w", volume.ErrNotFound, err)
	case errors.Is(err, task.ErrConflict):
		return fmt.Errorf("%w: %w", volume.ErrConflict, err)
	case errors.Is(err, task.ErrInvalidInput):
		return fmt.Errorf("%w: %w", volume.ErrInvalidInput, err)
	default:
		return err
	}
}

func registerVolumeTaskHandlers(runner *task.Runner, store volume.Store) error {
	return registerVolumeTaskHandlersWithLogger(runner, store, nil)
}

func registerVolumeTaskHandlersWithLogger(runner *task.Runner, store volume.Store, logger *slog.Logger) error {
	if runner == nil {
		return fmt.Errorf("%w: runner must not be nil", errInvalidInput)
	}
	if store == nil {
		return fmt.Errorf("%w: volume store must not be nil", errInvalidInput)
	}
	if logger == nil {
		logger = obs.DiscardLogger()
	}
	if err := registerBuildLayerCacheHandler(runner, store, logger); err != nil {
		return err
	}
	return registerReclaimLayerHandler(runner, store)
}

func registerBuildLayerCacheHandler(runner *task.Runner, store volume.Store, logger *slog.Logger) error {
	return runner.RegisterHandler(VolumeTaskModule, VolumeTaskKindBuildLayerCache, task.Handler{
		Run: func(ctx context.Context, t task.Task) (json.RawMessage, error) {
			var payload buildLayerCachePayload
			if err := json.Unmarshal(t.Payload, &payload); err != nil {
				return nil, task.Permanent(fmt.Errorf("%w: decode build_layer_cache payload: %w", volume.ErrInvalidInput, err))
			}
			if payload.TraceID != "" {
				ctx = obs.WithTraceID(ctx, payload.TraceID)
			}
			if err := layer.ValidateLayerID(payload.LayerID); err != nil {
				return nil, task.Permanent(fmt.Errorf("%w: %w", volume.ErrInvalidInput, err))
			}
			if payload.ParentLayerID != "" {
				if err := layer.ValidateLayerID(payload.ParentLayerID); err != nil {
					return nil, task.Permanent(fmt.Errorf("%w: %w", volume.ErrInvalidInput, err))
				}
			}
			if payload.DiskSizeBytes < 0 {
				return nil, task.Permanent(fmt.Errorf("%w: negative disk_size_bytes %d", volume.ErrInvalidInput, payload.DiskSizeBytes))
			}

			stats, err := store.BuildLayerCache(ctx, volume.LayerCacheBuildRequest{
				LayerID:       payload.LayerID,
				ParentLayerID: payload.ParentLayerID,
				DiskSizeBytes: payload.DiskSizeBytes,
			})
			if err != nil {
				if errors.Is(err, layer.ErrNotFound) {
					if reclaimErr := store.ReclaimLayer(ctx, payload.LayerID); reclaimErr != nil {
						logger.WarnContext(ctx, "volume.build_cache_reclaim_deleted_layer_failed",
							"layer_id", string(payload.LayerID),
							"error", reclaimErr,
						)
					}
					return marshalBuildCacheResult(buildLayerCacheResult{
						Skipped: true,
						Reason:  "layer_deleted",
						LayerID: payload.LayerID,
					})
				}
				if errors.Is(err, layer.ErrNotSealed) || errors.Is(err, volume.ErrInvalidInput) || errors.Is(err, layer.ErrInvalidInput) {
					return nil, task.Permanent(err)
				}
				return nil, err
			}

			if payload.VolumeID != "" && payload.CommitID != "" {
				if err := store.MarkCommitReady(ctx, volume.VolumeID(payload.VolumeID), volume.CommitID(payload.CommitID)); err != nil && !errors.Is(err, volume.ErrNotFound) {
					return nil, err
				}
			}

			layerID := stats.LayerID
			if layerID == "" {
				layerID = payload.LayerID
			}
			return marshalBuildCacheResult(buildLayerCacheResult{
				LayerID:                 layerID,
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
			if payload.TraceID != "" {
				ctx = obs.WithTraceID(ctx, payload.TraceID)
			}
			if payload.VolumeID == "" || payload.CommitID == "" {
				return nil
			}
			reason := t.LastError
			if runErr != nil {
				reason = runErr.Error()
			}
			if err := store.MarkCommitFailed(ctx, volume.VolumeID(payload.VolumeID), volume.CommitID(payload.CommitID), reason); err != nil && !errors.Is(err, volume.ErrNotFound) {
				return err
			}
			return nil
		},
	})
}

func registerReclaimLayerHandler(runner *task.Runner, store volume.Store) error {
	return runner.RegisterHandler(VolumeTaskModule, VolumeTaskKindReclaimLayer, task.Handler{
		Run: func(ctx context.Context, t task.Task) (json.RawMessage, error) {
			var payload reclaimLayerPayload
			if err := json.Unmarshal(t.Payload, &payload); err != nil {
				return nil, task.Permanent(fmt.Errorf("%w: decode reclaim_layer payload: %w", volume.ErrInvalidInput, err))
			}
			if payload.TraceID != "" {
				ctx = obs.WithTraceID(ctx, payload.TraceID)
			}
			if err := layer.ValidateLayerID(payload.LayerID); err != nil {
				return nil, task.Permanent(fmt.Errorf("%w: invalid layer_id: %w", volume.ErrInvalidInput, err))
			}
			if err := store.ReclaimLayer(ctx, payload.LayerID); err != nil {
				if errors.Is(err, volume.ErrInvalidInput) || errors.Is(err, layer.ErrInvalidInput) {
					return nil, task.Permanent(err)
				}
				return nil, err
			}
			return json.RawMessage(`{"reclaimed":true}`), nil
		},
	})
}

func marshalBuildCacheResult(res buildLayerCacheResult) (json.RawMessage, error) {
	raw, err := json.Marshal(res)
	if err != nil {
		return nil, fmt.Errorf("control: marshal build_layer_cache result: %w", err)
	}
	return json.RawMessage(raw), nil
}
