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

func (s *pgStore) Upper(ctx context.Context, volID VolumeID, branch string) (*Upper, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := ValidateRefName(branch); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var (
		volRow    sqlcgen.VolumeVolume
		branchRow sqlcgen.VolumeBranch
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
		branchRow, err = q.GetBranch(ctx, sqlcgen.GetBranchParams{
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

	return &Upper{
		store:        s,
		layers:       s.layers,
		volID:        volID,
		branch:       branch,
		baseCommitID: CommitID(branchRow.CommitID),
		baseLayerID:  layer.LayerID(commitRow.LayerID),
		layerID:      layer.LayerID(branchRow.UpperLayerID),
		quota:        Quota{MaxBytes: volRow.MaxBytes, MaxFiles: volRow.MaxFiles},
		usedBytes:    branchRow.UpperBytes,
		usedFiles:    branchRow.UpperFiles,
		dirty:        branchRow.UpperDirty,
	}, nil
}

func (s *pgStore) openTempUpperFromCommit(ctx context.Context, vol Volume, base Commit) (*Upper, error) {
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
		ephemeral:    true,
		usedBytes:    base.Usage.Bytes,
		usedFiles:    base.Usage.Files,
	}, nil
}

func (s *pgStore) Commit(ctx context.Context, volID VolumeID, branch string, opts CommitOptions) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Commit{}, err
	}
	if opts.ExpectedParent != "" {
		if err := ValidateCommitID(opts.ExpectedParent); err != nil {
			return Commit{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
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
	if opts.ExpectedParent != "" && preBranch.CommitID != string(opts.ExpectedParent) {
		return Commit{}, fmt.Errorf("%w: branch %q head is %s, expected %s", ErrConflict, branch, preBranch.CommitID, opts.ExpectedParent)
	}
	oldUpperID := layer.LayerID(preBranch.UpperLayerID)
	if oldUpperID == "" {
		return Commit{}, fmt.Errorf("%w: branch %q has no upper layer", ErrConflict, branch)
	}

	commitID, err := GenerateCommitID()
	if err != nil {
		return Commit{}, err
	}

	if _, err := s.layers.Seal(ctx, oldUpperID); err != nil {
		return Commit{}, mapLayerErr(err)
	}

	newUpper, err := s.layers.Clone(ctx, oldUpperID)
	if err != nil {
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
		if branchRow.UpperLayerID != string(oldUpperID) {
			return fmt.Errorf("%w: branch %q upper layer changed concurrently", ErrConflict, branch)
		}
		if opts.ExpectedParent != "" && branchRow.CommitID != string(opts.ExpectedParent) {
			return fmt.Errorf("%w: branch %q head is %s, expected %s", ErrConflict, branch, branchRow.CommitID, opts.ExpectedParent)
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
			oldUpperID,
			layer.LayerID(parentCommit.LayerID),
			s.diskSizeBytes(volRow.MaxBytes),
			dependsOnTaskID,
		)
		if err != nil {
			return err
		}

		commitRow, err = q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:            string(commitID),
			VolumeID:      string(volID),
			LayerID:       string(oldUpperID),
			ParentIds:     []string{branchRow.CommitID},
			MergedSubpath: "",
			Message:       opts.Message,
			Author:        opts.Author,
			SnapshotBytes: branchRow.UpperBytes,
			SnapshotFiles: branchRow.UpperFiles,
			CreatedAtNs:   now,
			Status:        string(CommitStatusProcessing),
			CacheTaskID:   string(cacheTask.ID),
			StatusError:   "",
		})
		if err != nil {
			return err
		}

		_, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:     string(volID),
			Name:         branch,
			CommitID:     string(commitID),
			UpperLayerID: string(newUpper.ID),
			UpperBytes:   branchRow.UpperBytes,
			UpperFiles:   branchRow.UpperFiles,
			UpperDirty:   false,
			UpdatedAtNs:  now,
		})
		return err
	})
	if err != nil {
		s.recoverSealedBranchUpper(volID, branch, oldUpperID, newUpper.ID)
		return Commit{}, err
	}

	return commitRowToCommit(commitRow), nil
}

func (s *pgStore) recoverSealedBranchUpper(volID VolumeID, branch string, oldUpperID, newUpperID layer.LayerID) {
	recCtx, cancel := context.WithTimeout(context.Background(), reclaimCleanupTimeout)
	defer cancel()

	swapped := false
	_ = s.withWriteTx(recCtx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		branchRow, err := q.GetBranchForUpdate(recCtx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     branch,
		})
		if err != nil {
			return err
		}
		if branchRow.UpperLayerID != string(oldUpperID) {
			return nil
		}
		if _, err := q.SwapBranchUpper(recCtx, sqlcgen.SwapBranchUpperParams{
			VolumeID:     string(volID),
			Name:         branch,
			UpperLayerID: string(newUpperID),
			UpperBytes:   branchRow.UpperBytes,
			UpperFiles:   branchRow.UpperFiles,
			UpperDirty:   branchRow.UpperDirty,
			UpdatedAtNs:  s.nowNS(),
		}); err != nil {
			return err
		}
		if err := s.scheduleReclaimTx(recCtx, tx, []reclaimTarget{{layerID: oldUpperID}}); err != nil {
			return err
		}
		swapped = true
		return nil
	})
	if !swapped {
		s.cleanupLayerNowOrReclaim(newUpperID)
	}
}

func (s *pgStore) commitMergedLayer(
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
	if preBranch.UpperDirty {
		return Commit{}, ErrUpperDirty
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

	newBranchUpper, err := s.layers.Clone(ctx, upper.layerID)
	if err != nil {
		upper.closed = true
		s.cleanupLayerNowOrReclaim(upper.layerID)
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
		if branchRow.UpperDirty {
			return ErrUpperDirty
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
			s.diskSizeBytes(volRow.MaxBytes),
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

		oldCleanUpperID := layer.LayerID(branchRow.UpperLayerID)
		if _, err := q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:     string(volID),
			Name:         branch,
			CommitID:     string(commitID),
			UpperLayerID: string(newBranchUpper.ID),
			UpperBytes:   upper.usedBytes,
			UpperFiles:   upper.usedFiles,
			UpperDirty:   false,
			UpdatedAtNs:  now,
		}); err != nil {
			return err
		}

		if oldCleanUpperID != "" {
			if err := s.scheduleReclaimTx(ctx, tx, []reclaimTarget{{layerID: oldCleanUpperID}}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		upper.closed = true
		s.cleanupLayerNowOrReclaim(newBranchUpper.ID)
		s.cleanupLayerNowOrReclaim(upper.layerID)
		return Commit{}, err
	}

	upper.closed = true
	return commitRowToCommit(commitRow), nil
}
