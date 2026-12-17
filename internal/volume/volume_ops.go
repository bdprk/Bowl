package volume

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

func (s *pgStore) CreateVolume(ctx context.Context, opts CreateVolumeOptions) (Volume, Commit, error) {
	if ctx == nil {
		return Volume{}, Commit{}, ErrNilContext
	}
	if err := validateQuota(opts.Quota); err != nil {
		return Volume{}, Commit{}, err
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

	layerMeta, err := s.layers.Create(ctx)
	if err != nil {
		return Volume{}, Commit{}, err
	}
	if _, err := s.layers.Seal(ctx, layerMeta.ID); err != nil {
		_ = s.layers.Delete(context.Background(), layerMeta.ID)
		return Volume{}, Commit{}, err
	}

	var (
		volRow    sqlcgen.VolumeVolume
		commitRow sqlcgen.VolumeCommit
	)
	now := s.nowNS()
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		volRow, err = q.InsertVolume(ctx, sqlcgen.InsertVolumeParams{
			ID:            string(volID),
			Name:          opts.Name,
			DefaultBranch: defaultBranch,
			MaxBytes:      opts.Quota.MaxBytes,
			MaxFiles:      opts.Quota.MaxFiles,
			CreatedAtNs:   now,
			UpdatedAtNs:   now,
		})
		if err != nil {
			if isUniqueViolation(err) {
				return ErrAlreadyExists
			}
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
			SnapshotBytes: 0,
			SnapshotFiles: 0,
			CreatedAtNs:   now,
		})
		if err != nil {
			return err
		}

		_, err = q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
			VolumeID:    string(volID),
			Name:        defaultBranch,
			CommitID:    string(commitID),
			CreatedAtNs: now,
			UpdatedAtNs: now,
		})
		return err
	})
	if err != nil {
		_ = s.layers.Delete(context.Background(), layerMeta.ID)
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

	var row sqlcgen.VolumeVolume
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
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

	var layerIDs []string
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(id)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		var err error
		layerIDs, err = q.ListVolumeLayerIDs(ctx, string(id))
		if err != nil {
			return err
		}
		_, err = q.DeleteVolume(ctx, string(id))
		return err
	})
	if err != nil {
		return err
	}
	s.enqueueLayerDeletes(layerIDs)
	return nil
}
