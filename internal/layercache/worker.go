package layercache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/task"
)

type CommitStatusUpdater interface {
	MarkCommitReady(ctx context.Context, volID, commitID string) error
	MarkCommitFailed(ctx context.Context, volID, commitID, reason string) error
}

func RegisterTaskHandlers(runner *task.Runner, store Store, commits CommitStatusUpdater) error {
	if runner == nil {
		return fmt.Errorf("%w: runner must not be nil", ErrInvalidInput)
	}
	if store == nil {
		return fmt.Errorf("%w: store must not be nil", ErrInvalidInput)
	}

	return runner.RegisterHandler(TaskModule, TaskKindBuild, task.Handler{
		Run: func(ctx context.Context, t task.Task) (json.RawMessage, error) {
			var payload BuildTaskPayload
			if err := json.Unmarshal(t.Payload, &payload); err != nil {
				return nil, task.Permanent(fmt.Errorf("%w: decode build task payload: %w", ErrInvalidInput, err))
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

			entry, stats, err := store.Build(ctx, BuildRequest{
				LayerID:       payload.LayerID,
				ParentLayerID: payload.ParentLayerID,
				DiskSizeBytes: payload.DiskSizeBytes,
			})
			if err != nil {
				if errors.Is(err, layer.ErrNotFound) {
					_ = store.Delete(ctx, payload.LayerID)
					return marshalTaskResult(BuildTaskResult{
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

			if commits != nil && payload.VolumeID != "" && payload.CommitID != "" {
				if err := commits.MarkCommitReady(ctx, payload.VolumeID, payload.CommitID); err != nil {
					return nil, err
				}
			}

			return marshalTaskResult(BuildTaskResult{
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
			if commits == nil {
				return nil
			}
			var payload BuildTaskPayload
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
			return commits.MarkCommitFailed(ctx, payload.VolumeID, payload.CommitID, reason)
		},
	})
}

func marshalTaskResult(res BuildTaskResult) (json.RawMessage, error) {
	raw, err := json.Marshal(res)
	if err != nil {
		return nil, fmt.Errorf("layercache: marshal task result: %w", err)
	}
	return json.RawMessage(raw), nil
}
