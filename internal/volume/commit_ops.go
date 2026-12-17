package volume

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

func (s *pgStore) GetCommit(ctx context.Context, volID VolumeID, commitID CommitID) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := ValidateCommitID(commitID); err != nil {
		return Commit{}, err
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}

	row, err := s.queries.GetCommit(ctx, sqlcgen.GetCommitParams{
		VolumeID: string(volID),
		ID:       string(commitID),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Commit{}, ErrNotFound
		}
		return Commit{}, err
	}
	return commitRowToCommit(row), nil
}

func (s *pgStore) OpenUpper(ctx context.Context, volID VolumeID, baseRef string) (*Upper, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := validateRefInput(baseRef); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var (
		volRow    sqlcgen.VolumeVolume
		commitRow sqlcgen.VolumeCommit
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		volRow, err = q.GetVolume(ctx, string(volID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		commitRow, err = resolveRefTx(ctx, q, volID, baseRef)
		return err
	})
	if err != nil {
		return nil, err
	}

	return s.openUpperFromCommit(ctx, volumeRowToVolume(volRow), commitRowToCommit(commitRow))
}

func (s *pgStore) openUpperFromCommit(ctx context.Context, vol Volume, base Commit) (*Upper, error) {
	cloned, err := s.layers.Clone(ctx, base.LayerID)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	return &Upper{
		layers:       s.layers,
		volID:        vol.ID,
		baseCommitID: base.ID,
		baseLayerID:  base.LayerID,
		layerID:      cloned.ID,
		quota:        vol.Quota,
		usedBytes:    base.Usage.Bytes,
		usedFiles:    base.Usage.Files,
	}, nil
}

func (s *pgStore) openUpperOnBranch(ctx context.Context, volID VolumeID, branch string) (*Upper, error) {
	var (
		volRow    sqlcgen.VolumeVolume
		commitRow sqlcgen.VolumeCommit
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		volRow, err = q.GetVolume(ctx, string(volID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		branchRow, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(volID),
			Name:     branch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		commitRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       branchRow.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s.openUpperFromCommit(ctx, volumeRowToVolume(volRow), commitRowToCommit(commitRow))
}

func (s *pgStore) Commit(ctx context.Context, volID VolumeID, branch string, upper *Upper, opts CommitOptions) (Commit, error) {
	return s.commitUpper(ctx, volID, branch, upper, "", "", opts.Message, opts.Author)
}

func (s *pgStore) commitUpper(
	ctx context.Context,
	volID VolumeID,
	branch string,
	upper *Upper,
	secondParent CommitID,
	mergedSubpath string,
	message string,
	author string,
) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Commit{}, err
	}
	if upper == nil {
		return Commit{}, fmt.Errorf("%w: upper must not be nil", ErrInvalidInput)
	}
	if upper.VolumeID() != volID {
		return Commit{}, fmt.Errorf("%w: upper belongs to volume %q, not %q", ErrInvalidInput, upper.VolumeID(), volID)
	}
	if secondParent != "" {
		if err := ValidateCommitID(secondParent); err != nil {
			return Commit{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}

	upper.mu.Lock()
	defer upper.mu.Unlock()
	if upper.closed {
		return Commit{}, ErrUpperClosed
	}

	if _, err := s.queries.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     branch,
	}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Commit{}, ErrNotFound
		}
		return Commit{}, err
	}

	commitID, err := GenerateCommitID()
	if err != nil {
		return Commit{}, err
	}

	if _, err := s.layers.Seal(ctx, upper.layerID); err != nil {
		return Commit{}, mapLayerErr(err)
	}

	var commitRow sqlcgen.VolumeCommit
	now := s.nowNS()
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		branchRow, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     branch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}

		parentIDs := []string{branchRow.CommitID}
		if secondParent != "" {
			parentIDs = append(parentIDs, string(secondParent))
		}

		commitRow, err = q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:            string(commitID),
			VolumeID:      string(volID),
			LayerID:       string(upper.layerID),
			ParentIds:     parentIDs,
			MergedSubpath: mergedSubpath,
			Message:       message,
			Author:        author,
			SnapshotBytes: upper.usedBytes,
			SnapshotFiles: upper.usedFiles,
			CreatedAtNs:   now,
		})
		if err != nil {
			return err
		}

		_, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:    string(volID),
			Name:        branch,
			CommitID:    string(commitID),
			UpdatedAtNs: now,
		})
		return err
	})
	if err != nil {

		upper.closed = true
		s.enqueueLayerDeletes([]string{string(upper.layerID)})
		return Commit{}, err
	}

	upper.closed = true
	return commitRowToCommit(commitRow), nil
}
