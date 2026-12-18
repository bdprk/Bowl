package volume

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/task"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const (
	waitCommitInitialInterval = 10 * time.Millisecond
	waitCommitMaxInterval     = 200 * time.Millisecond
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

func (s *pgStore) MarkCommitReady(ctx context.Context, volID VolumeID, commitID CommitID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return err
	}
	if err := ValidateCommitID(commitID); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		row, err := q.GetCommitForUpdate(ctx, sqlcgen.GetCommitForUpdateParams{
			VolumeID: string(volID),
			ID:       string(commitID),
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if row.Status == string(CommitStatusSuccess) {
			return nil
		}
		_, err = q.MarkCommitReady(ctx, sqlcgen.MarkCommitReadyParams{
			VolumeID: string(volID),
			ID:       string(commitID),
		})
		return err
	})
}

func (s *pgStore) MarkCommitFailed(ctx context.Context, volID VolumeID, commitID CommitID, reason string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return err
	}
	if err := ValidateCommitID(commitID); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		row, err := q.GetCommitForUpdate(ctx, sqlcgen.GetCommitForUpdateParams{
			VolumeID: string(volID),
			ID:       string(commitID),
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if row.Status != string(CommitStatusProcessing) {
			return nil
		}
		_, err = q.MarkCommitFailed(ctx, sqlcgen.MarkCommitFailedParams{
			VolumeID:    string(volID),
			ID:          string(commitID),
			StatusError: reason,
		})
		return err
	})
}

func (s *pgStore) RetryCommitCache(ctx context.Context, volID VolumeID, commitID CommitID, opts task.RetryOptions) (Commit, error) {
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

	var updated sqlcgen.VolumeCommit
	err := s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		row, err := q.GetCommitForUpdate(ctx, sqlcgen.GetCommitForUpdateParams{
			VolumeID: string(volID),
			ID:       string(commitID),
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if row.CacheTaskID == "" {
			return fmt.Errorf("%w: commit %s has no cache task", ErrConflict, commitID)
		}

		switch CommitStatus(row.Status) {
		case CommitStatusFailed:
			updated, err = q.ResetCommitProcessing(ctx, sqlcgen.ResetCommitProcessingParams{
				VolumeID: string(volID),
				ID:       string(commitID),
			})
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return ErrConflict
				}
				return err
			}
			if _, err := s.tasks.RetryTx(ctx, tx, task.TaskID(row.CacheTaskID), opts); err != nil {
				return mapTaskErr(err)
			}
			return nil
		case CommitStatusProcessing:
			if !opts.BypassDependency {
				return fmt.Errorf("%w: commit %s is processing and BypassDependency is false", ErrConflict, commitID)
			}
			if _, err := s.tasks.RetryTx(ctx, tx, task.TaskID(row.CacheTaskID), opts); err != nil {
				return mapTaskErr(err)
			}
			updated = row
			return nil
		default:
			return fmt.Errorf("%w: commit %s in status %s cannot be retried", ErrConflict, commitID, row.Status)
		}
	})
	if err != nil {
		return Commit{}, err
	}
	return commitRowToCommit(updated), nil
}

func (s *pgStore) WaitCommitReady(ctx context.Context, volID VolumeID, commitID CommitID) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := ValidateCommitID(commitID); err != nil {
		return Commit{}, err
	}

	interval := waitCommitInitialInterval
	for {
		commit, err := s.GetCommit(ctx, volID, commitID)
		if err != nil {
			return Commit{}, err
		}
		switch commit.Status {
		case CommitStatusSuccess:
			return commit, nil
		case CommitStatusFailed:
			if commit.StatusError != "" {
				return Commit{}, fmt.Errorf("%w: %s", ErrCommitFailed, commit.StatusError)
			}
			return Commit{}, ErrCommitFailed
		}

		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return Commit{}, ctx.Err()
		case <-timer.C:
		}
		if interval < waitCommitMaxInterval {
			interval *= 2
			if interval > waitCommitMaxInterval {
				interval = waitCommitMaxInterval
			}
		}
	}
}

func (s *pgStore) ReadExtent(ctx context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n, err := s.layers.ReadExtent(ctx, ext, dst, relOff)
	return n, mapLayerErr(err)
}

func (s *pgStore) ReadExtentBatch(ctx context.Context, reqs []layer.ExtentReadRequest) ([]layer.ExtentReadResult, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	results, err := s.layers.ReadExtentBatch(ctx, reqs)
	for i := range results {
		if results[i].Err != nil {
			results[i].Err = mapLayerErr(results[i].Err)
		}
	}
	return results, mapLayerErr(err)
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
	return s.commitUpper(ctx, volID, branch, upper, opts.ExpectedParent, "", "", opts.Message, opts.Author)
}

func (s *pgStore) commitUpper(
	ctx context.Context,
	volID VolumeID,
	branch string,
	upper *Upper,
	expectedParent CommitID,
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
	if expectedParent != "" {
		if err := ValidateCommitID(expectedParent); err != nil {
			return Commit{}, err
		}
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

	preBranch, err := s.queries.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     branch,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Commit{}, ErrNotFound
		}
		return Commit{}, err
	}
	if expectedParent != "" && preBranch.CommitID != string(expectedParent) {
		return Commit{}, fmt.Errorf("%w: branch %q head is %s, expected %s", ErrConflict, branch, preBranch.CommitID, expectedParent)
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
	err = s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		volRow, err := q.GetVolumeForUpdate(ctx, string(volID))
		if err != nil {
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
		if expectedParent != "" && branchRow.CommitID != string(expectedParent) {
			return fmt.Errorf("%w: branch %q head is %s, expected %s", ErrConflict, branch, branchRow.CommitID, expectedParent)
		}

		parentCommit, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       branchRow.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}

		var dependsOnTaskID task.TaskID
		if parentCommit.Status != string(CommitStatusSuccess) && parentCommit.CacheTaskID != "" {
			dependsOnTaskID = task.TaskID(parentCommit.CacheTaskID)
		}

		cacheTask, err := s.enqueueBuildCacheTx(
			ctx,
			tx,
			volID,
			commitID,
			upper.layerID,
			layer.LayerID(parentCommit.LayerID),
			s.ext4DiskSizeBytes(volRow.MaxBytes),
			dependsOnTaskID,
		)
		if err != nil {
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
			Status:        string(CommitStatusProcessing),
			CacheTaskID:   string(cacheTask.ID),
			StatusError:   "",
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
		s.enqueueStandaloneReclaim(upper.layerID)
		return Commit{}, err
	}

	upper.closed = true
	return commitRowToCommit(commitRow), nil
}
