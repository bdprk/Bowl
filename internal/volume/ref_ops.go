package volume

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

func (s *pgStore) ResolveRef(ctx context.Context, volID VolumeID, ref string) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := validateRefInput(ref); err != nil {
		return Commit{}, err
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}

	var row sqlcgen.VolumeCommit
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		row, err = resolveRefTx(ctx, q, volID, ref)
		return err
	})
	if err != nil {
		return Commit{}, err
	}
	return commitRowToCommit(row), nil
}

func (s *pgStore) CreateBranch(ctx context.Context, volID VolumeID, name, fromRef string) (Branch, error) {
	if ctx == nil {
		return Branch{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Branch{}, err
	}
	if err := validateRefInput(fromRef); err != nil {
		return Branch{}, err
	}
	if err := ctx.Err(); err != nil {
		return Branch{}, err
	}

	var row sqlcgen.VolumeBranch
	err := s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		target, err := resolveRefTx(ctx, q, volID, fromRef)
		if err != nil {
			return err
		}
		now := s.nowNS()
		row, err = q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
			VolumeID:    string(volID),
			Name:        name,
			CommitID:    target.ID,
			CreatedAtNs: now,
			UpdatedAtNs: now,
		})
		if err != nil {
			if isUniqueViolation(err) {
				return ErrAlreadyExists
			}
			return err
		}
		return nil
	})
	if err != nil {
		return Branch{}, err
	}
	return branchRowToBranch(row), nil
}

func (s *pgStore) GetBranch(ctx context.Context, volID VolumeID, name string) (Branch, error) {
	if ctx == nil {
		return Branch{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Branch{}, err
	}
	if err := ctx.Err(); err != nil {
		return Branch{}, err
	}

	row, err := s.queries.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     name,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Branch{}, ErrNotFound
		}
		return Branch{}, err
	}
	return branchRowToBranch(row), nil
}

func (s *pgStore) ListBranches(ctx context.Context, volID VolumeID) ([]Branch, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var rows []sqlcgen.VolumeBranch
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolume(ctx, string(volID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		var err error
		rows, err = q.ListBranches(ctx, string(volID))
		return err
	})
	if err != nil {
		return nil, err
	}

	out := make([]Branch, len(rows))
	for i, row := range rows {
		out[i] = branchRowToBranch(row)
	}
	return out, nil
}

func (s *pgStore) ResetBranch(ctx context.Context, volID VolumeID, name, targetRef string, opts ResetBranchOptions) (Branch, error) {
	if ctx == nil {
		return Branch{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Branch{}, err
	}
	if err := validateRefInput(targetRef); err != nil {
		return Branch{}, err
	}
	if err := ctx.Err(); err != nil {
		return Branch{}, err
	}

	var row sqlcgen.VolumeBranch
	err := s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if _, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     name,
		}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		now := s.nowNS()
		if _, err := q.DeleteExpiredMounts(ctx, now); err != nil {
			return err
		}
		activeMounts, err := q.CountActiveBranchMounts(ctx, sqlcgen.CountActiveBranchMountsParams{
			VolumeID:    string(volID),
			Branch:      name,
			ExpiresAtNs: now,
		})
		if err != nil {
			return err
		}
		if activeMounts > 0 {
			return ErrMountActive
		}
		target, err := resolveRefTx(ctx, q, volID, targetRef)
		if err != nil {
			return err
		}
		row, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:    string(volID),
			Name:        name,
			CommitID:    target.ID,
			UpdatedAtNs: now,
		})
		if err != nil {
			return err
		}
		if opts.Prune {
			reclaimed, err := q.DeleteUnreachableCommits(ctx, string(volID))
			if err != nil {
				return err
			}
			return s.scheduleReclaimTx(ctx, tx, reclaimTargetsFromDeletedCommits(reclaimed))
		}
		return nil
	})
	if err != nil {
		return Branch{}, err
	}
	return branchRowToBranch(row), nil
}

func (s *pgStore) DeleteBranch(ctx context.Context, volID VolumeID, name string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return err
	}
	if err := ValidateRefName(name); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		vol, err := q.GetVolumeForUpdate(ctx, string(volID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if name == vol.DefaultBranch {
			return ErrProtectedBranch
		}
		if _, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     name,
		}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		now := s.nowNS()
		if _, err := q.DeleteExpiredMounts(ctx, now); err != nil {
			return err
		}
		activeMounts, err := q.CountActiveBranchMounts(ctx, sqlcgen.CountActiveBranchMountsParams{
			VolumeID:    string(volID),
			Branch:      name,
			ExpiresAtNs: now,
		})
		if err != nil {
			return err
		}
		if activeMounts > 0 {
			return ErrMountActive
		}
		n, err := q.DeleteBranch(ctx, sqlcgen.DeleteBranchParams{
			VolumeID: string(volID),
			Name:     name,
		})
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		reclaimed, err := q.DeleteUnreachableCommits(ctx, string(volID))
		if err != nil {
			return err
		}
		return s.scheduleReclaimTx(ctx, tx, reclaimTargetsFromDeletedCommits(reclaimed))
	})
}

func (s *pgStore) CreateTag(ctx context.Context, volID VolumeID, name, targetRef, message string) (Tag, error) {
	if ctx == nil {
		return Tag{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Tag{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Tag{}, err
	}
	if err := validateRefInput(targetRef); err != nil {
		return Tag{}, err
	}
	if err := ctx.Err(); err != nil {
		return Tag{}, err
	}

	var row sqlcgen.VolumeTag
	err := s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		target, err := resolveRefTx(ctx, q, volID, targetRef)
		if err != nil {
			return err
		}
		row, err = q.InsertTag(ctx, sqlcgen.InsertTagParams{
			VolumeID:    string(volID),
			Name:        name,
			CommitID:    target.ID,
			Message:     message,
			CreatedAtNs: s.nowNS(),
		})
		if err != nil {
			if isUniqueViolation(err) {
				return ErrAlreadyExists
			}
			return err
		}
		return nil
	})
	if err != nil {
		return Tag{}, err
	}
	return tagRowToTag(row), nil
}

func (s *pgStore) GetTag(ctx context.Context, volID VolumeID, name string) (Tag, error) {
	if ctx == nil {
		return Tag{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Tag{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Tag{}, err
	}
	if err := ctx.Err(); err != nil {
		return Tag{}, err
	}

	row, err := s.queries.GetTag(ctx, sqlcgen.GetTagParams{
		VolumeID: string(volID),
		Name:     name,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Tag{}, ErrNotFound
		}
		return Tag{}, err
	}
	return tagRowToTag(row), nil
}

func (s *pgStore) ListTags(ctx context.Context, volID VolumeID) ([]Tag, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var rows []sqlcgen.VolumeTag
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolume(ctx, string(volID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		var err error
		rows, err = q.ListTags(ctx, string(volID))
		return err
	})
	if err != nil {
		return nil, err
	}

	out := make([]Tag, len(rows))
	for i, row := range rows {
		out[i] = tagRowToTag(row)
	}
	return out, nil
}

func (s *pgStore) DeleteTag(ctx context.Context, volID VolumeID, name string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return err
	}
	if err := ValidateRefName(name); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		n, err := q.DeleteTag(ctx, sqlcgen.DeleteTagParams{
			VolumeID: string(volID),
			Name:     name,
		})
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		reclaimed, err := q.DeleteUnreachableCommits(ctx, string(volID))
		if err != nil {
			return err
		}
		return s.scheduleReclaimTx(ctx, tx, reclaimTargetsFromDeletedCommits(reclaimed))
	})
}
