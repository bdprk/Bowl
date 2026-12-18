package volume

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

func (s *pgStore) CreateVolume(ctx context.Context, opts CreateVolumeOptions) (Volume, Commit, error) {
	if ctx == nil {
		return Volume{}, Commit{}, ErrNilContext
	}
	if err := validateQuota(opts.Quota); err != nil {
		return Volume{}, Commit{}, err
	}
	quota := s.normalizeQuota(opts.Quota)

	kind := opts.Kind
	if kind == "" {
		kind = VolumeKindData
	}
	var (
		imageRef      string
		parentLayerID layer.LayerID
		initialUsage  Usage
	)
	switch kind {
	case VolumeKindData:
		if opts.Rootfs != nil {
			return Volume{}, Commit{}, fmt.Errorf("%w: rootfs source is only valid for rootfs volumes", ErrInvalidInput)
		}
	case VolumeKindRootfs:
		if opts.Rootfs == nil {
			return Volume{}, Commit{}, fmt.Errorf("%w: rootfs source is required for rootfs volumes", ErrInvalidInput)
		}
		if err := validateNonEmptyText("image_ref", opts.Rootfs.ImageRef); err != nil {
			return Volume{}, Commit{}, err
		}
		if err := layer.ValidateLayerID(opts.Rootfs.BaseLayerID); err != nil {
			return Volume{}, Commit{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		if opts.Rootfs.BaseUsage.Bytes < 0 || opts.Rootfs.BaseUsage.Files < 0 {
			return Volume{}, Commit{}, fmt.Errorf("%w: rootfs base usage must not be negative", ErrInvalidInput)
		}
		if quota.MaxBytes > 0 && opts.Rootfs.BaseUsage.Bytes > quota.MaxBytes {
			return Volume{}, Commit{}, ErrQuotaExceeded
		}
		if quota.MaxFiles > 0 && opts.Rootfs.BaseUsage.Files > quota.MaxFiles {
			return Volume{}, Commit{}, ErrQuotaExceeded
		}
		imageRef = opts.Rootfs.ImageRef
		parentLayerID = opts.Rootfs.BaseLayerID
		initialUsage = opts.Rootfs.BaseUsage
	default:
		return Volume{}, Commit{}, fmt.Errorf("%w: invalid volume kind %q", ErrInvalidInput, kind)
	}

	volID := opts.ID
	if volID == "" {
		var err error
		volID, err = GenerateVolumeID()
		if err != nil {
			return Volume{}, Commit{}, err
		}
	} else if err := ValidateVolumeID(volID); err != nil {
		return Volume{}, Commit{}, err
	}

	defaultBranch := opts.DefaultBranch
	if defaultBranch == "" {
		defaultBranch = DefaultBranchName
	} else if err := ValidateRefName(defaultBranch); err != nil {
		return Volume{}, Commit{}, err
	}

	if err := ctx.Err(); err != nil {
		return Volume{}, Commit{}, err
	}

	commitID, err := GenerateCommitID()
	if err != nil {
		return Volume{}, Commit{}, err
	}

	var layerMeta layer.LayerMeta
	if kind == VolumeKindRootfs {
		layerMeta, err = s.layers.Clone(ctx, parentLayerID)
	} else {
		layerMeta, err = s.layers.Create(ctx)
	}
	if err != nil {
		return Volume{}, Commit{}, mapLayerErr(err)
	}
	if _, err := s.layers.Seal(ctx, layerMeta.ID); err != nil {
		s.cleanupLayerNowOrReclaim(layerMeta.ID)
		return Volume{}, Commit{}, mapLayerErr(err)
	}

	upperMeta, err := s.layers.Clone(ctx, layerMeta.ID)
	if err != nil {
		s.cleanupLayerNowOrReclaim(layerMeta.ID)
		return Volume{}, Commit{}, mapLayerErr(err)
	}

	var (
		volRow    sqlcgen.VolumeVolume
		commitRow sqlcgen.VolumeCommit
	)
	now := s.nowNS()
	err = s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		var err error
		volRow, err = q.InsertVolume(ctx, sqlcgen.InsertVolumeParams{
			ID:            string(volID),
			Name:          opts.Name,
			Kind:          string(kind),
			ImageRef:      imageRef,
			DefaultBranch: defaultBranch,
			MaxBytes:      quota.MaxBytes,
			MaxFiles:      quota.MaxFiles,
			CreatedAtNs:   now,
			UpdatedAtNs:   now,
		})
		if err != nil {
			if isUniqueViolation(err) {
				return ErrAlreadyExists
			}
			return err
		}

		cacheTask, err := s.enqueueBuildCacheTx(ctx, tx, volID, commitID, layerMeta.ID, parentLayerID, quota.MaxBytes, "")
		if err != nil {
			return err
		}

		commitRow, err = q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:            string(commitID),
			VolumeID:      string(volID),
			LayerID:       string(layerMeta.ID),
			ParentIds:     []string{},
			MergedSubpath: "",
			Message:       opts.Message,
			Author:        opts.Author,
			SnapshotBytes: initialUsage.Bytes,
			SnapshotFiles: initialUsage.Files,
			CreatedAtNs:   now,
			Status:        string(CommitStatusProcessing),
			CacheTaskID:   string(cacheTask.ID),
			StatusError:   "",
		})
		if err != nil {
			return err
		}

		_, err = q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
			VolumeID:     string(volID),
			Name:         defaultBranch,
			CommitID:     string(commitID),
			CreatedAtNs:  now,
			UpdatedAtNs:  now,
			UpperLayerID: string(upperMeta.ID),
			UpperBytes:   initialUsage.Bytes,
			UpperFiles:   initialUsage.Files,
			UpperDirty:   false,
		})
		return err
	})
	if err != nil {
		s.cleanupLayerNowOrReclaim(upperMeta.ID)
		s.cleanupLayerNowOrReclaim(layerMeta.ID)
		return Volume{}, Commit{}, err
	}

	return volumeRowToVolume(volRow), commitRowToCommit(commitRow), nil
}

func (s *pgStore) GetVolume(ctx context.Context, id VolumeID) (Volume, error) {
	if ctx == nil {
		return Volume{}, ErrNilContext
	}
	if err := ValidateVolumeID(id); err != nil {
		return Volume{}, err
	}
	if err := ctx.Err(); err != nil {
		return Volume{}, err
	}

	row, err := s.queries.GetVolume(ctx, string(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Volume{}, ErrNotFound
		}
		return Volume{}, err
	}
	return volumeRowToVolume(row), nil
}

func (s *pgStore) ListVolumes(ctx context.Context) ([]Volume, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	rows, err := s.queries.ListVolumes(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Volume, len(rows))
	for i, row := range rows {
		out[i] = volumeRowToVolume(row)
	}
	return out, nil
}

func (s *pgStore) UpdateQuota(ctx context.Context, id VolumeID, quota Quota) (Volume, error) {
	if ctx == nil {
		return Volume{}, ErrNilContext
	}
	if err := ValidateVolumeID(id); err != nil {
		return Volume{}, err
	}
	if err := validateQuota(quota); err != nil {
		return Volume{}, err
	}
	if err := ctx.Err(); err != nil {
		return Volume{}, err
	}
	quota = s.normalizeQuota(quota)

	var row sqlcgen.VolumeVolume
	err := s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		var err error
		row, err = q.UpdateVolumeQuota(ctx, sqlcgen.UpdateVolumeQuotaParams{
			ID:          string(id),
			MaxBytes:    quota.MaxBytes,
			MaxFiles:    quota.MaxFiles,
			UpdatedAtNs: s.nowNS(),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return err
	})
	if err != nil {
		return Volume{}, err
	}
	return volumeRowToVolume(row), nil
}

func (s *pgStore) DeleteVolume(ctx context.Context, id VolumeID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateVolumeID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	err := s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(id)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		now := s.nowNS()
		if _, err := q.DeleteExpiredMounts(ctx, now); err != nil {
			return err
		}
		activeMounts, err := q.CountActiveVolumeMounts(ctx, sqlcgen.CountActiveVolumeMountsParams{
			VolumeID:    string(id),
			ExpiresAtNs: now,
		})
		if err != nil {
			return err
		}
		if activeMounts > 0 {
			return ErrMountActive
		}
		commitLayers, err := q.ListVolumeLayersForReclaim(ctx, string(id))
		if err != nil {
			return err
		}
		upperLayers, err := q.ListVolumeBranchUppersForReclaim(ctx, string(id))
		if err != nil {
			return err
		}
		if _, err := q.DeleteVolume(ctx, string(id)); err != nil {
			return err
		}
		targets := make([]reclaimTarget, 0, len(upperLayers)+len(commitLayers))
		targets = append(targets, reclaimTargetsFromLayerIDs(upperLayers)...)
		targets = append(targets, reclaimTargetsFromVolumeLayers(commitLayers)...)
		return s.scheduleReclaimTx(ctx, tx, targets)
	})
	if err != nil {
		return err
	}
	s.removeVolumeDeltaDir(id)
	return nil
}
