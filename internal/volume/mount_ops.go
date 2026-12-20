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

func validateMountMode(mode MountMode) error {
	switch mode {
	case MountModeRO, MountModeRW:
		return nil
	default:
		return fmt.Errorf("%w: invalid mount mode %q", ErrInvalidInput, mode)
	}
}

func validateMountHolderKind(kind MountHolderKind) error {
	switch kind {
	case MountHolderSandbox, MountHolderFUSE:
		return nil
	default:
		return fmt.Errorf("%w: invalid mount holder kind %q", ErrInvalidInput, kind)
	}
}

func isSubpathGoneErr(err error) bool {
	return errors.Is(err, ErrNotFound) ||
		errors.Is(err, layer.ErrNotFound) ||
		errors.Is(err, layer.ErrNotDir) ||
		errors.Is(err, layer.ErrLoop)
}

func (s *pgStore) resolveFuseSubpath(ctx context.Context, upperLayerID, commitLayerID layer.LayerID, cleanSubpath string) (layer.LayerID, layer.Ino, error) {
	targetLayerID := upperLayerID
	if targetLayerID == "" {
		targetLayerID = commitLayerID
	}
	attr, err := s.layers.ResolvePath(ctx, targetLayerID, cleanSubpath, true)
	if err != nil {
		return "", 0, mapLayerErr(err)
	}
	if attr.Kind != layer.KindDir {
		return "", 0, layer.ErrNotDir
	}
	return targetLayerID, attr.Ino, nil
}

func (s *pgStore) AcquireMount(ctx context.Context, opts AcquireMountOptions) (Mount, error) {
	if ctx == nil {
		return Mount{}, ErrNilContext
	}
	if err := ValidateVolumeID(opts.VolumeID); err != nil {
		return Mount{}, err
	}
	if err := ValidateRefName(opts.Branch); err != nil {
		return Mount{}, err
	}
	if err := validateMountMode(opts.Mode); err != nil {
		return Mount{}, err
	}
	if err := validateMountHolderKind(opts.HolderKind); err != nil {
		return Mount{}, err
	}
	if err := validateNonEmptyText("holder_id", opts.HolderID); err != nil {
		return Mount{}, err
	}
	cleanSubpath, err := NormalizePath(opts.Subpath)
	if err != nil {
		return Mount{}, err
	}
	if opts.HolderKind == MountHolderSandbox && cleanSubpath != "/" {
		return Mount{}, fmt.Errorf("%w: sandbox mount does not support subpath", ErrInvalidInput)
	}
	if opts.TTL < 0 {
		return Mount{}, fmt.Errorf("%w: TTL must not be negative", ErrInvalidInput)
	}
	ttl := opts.TTL
	if ttl == 0 {
		ttl = DefaultMountTTL
	}
	if err := ctx.Err(); err != nil {
		return Mount{}, err
	}

	s.evictExpiredFuseSessions(ctx)

	mountID, err := GenerateMountID()
	if err != nil {
		return Mount{}, err
	}

	var (
		mountRow      sqlcgen.VolumeMount
		branchRow     sqlcgen.VolumeBranch
		commitRow     sqlcgen.VolumeCommit
		targetLayerID layer.LayerID
		rootIno       = layer.RootIno
	)
	err = s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		now := s.nowNS()
		if _, err := q.GetVolumeForUpdate(ctx, string(opts.VolumeID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		var err error
		branchRow, err = q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(opts.VolumeID),
			Name:     opts.Branch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if _, err := q.DeleteExpiredMounts(ctx, now); err != nil {
			return err
		}
		commitRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(opts.VolumeID),
			ID:       branchRow.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}

		switch CommitStatus(commitRow.Status) {
		case CommitStatusProcessing:
			return fmt.Errorf("%w: commit %s is processing", ErrCommitNotReady, commitRow.ID)
		case CommitStatusFailed:
			if commitRow.StatusError != "" {
				return fmt.Errorf("%w: %s", ErrCommitFailed, commitRow.StatusError)
			}
			return ErrCommitFailed
		case CommitStatusSuccess:
		default:
			return fmt.Errorf("%w: unexpected commit status %q", ErrCommitNotReady, commitRow.Status)
		}

		otherCount, err := q.CountActiveBranchMountsOtherKind(ctx, sqlcgen.CountActiveBranchMountsOtherKindParams{
			VolumeID:    string(opts.VolumeID),
			Branch:      opts.Branch,
			HolderKind:  string(opts.HolderKind),
			ExpiresAtNs: now,
		})
		if err != nil {
			return err
		}
		if otherCount > 0 {
			return ErrMountActive
		}

		if opts.HolderKind == MountHolderFUSE {
			targetLayerID, rootIno, err = s.resolveFuseSubpath(
				ctx,
				layer.LayerID(branchRow.UpperLayerID),
				layer.LayerID(commitRow.LayerID),
				cleanSubpath,
			)
			if err != nil {
				return err
			}
		}

		mountRow, err = q.InsertMount(ctx, sqlcgen.InsertMountParams{
			ID:            string(mountID),
			VolumeID:      string(opts.VolumeID),
			Branch:        opts.Branch,
			Mode:          string(opts.Mode),
			HolderKind:    string(opts.HolderKind),
			HolderID:      opts.HolderID,
			Subpath:       cleanSubpath,
			CreatedAtNs:   now,
			HeartbeatAtNs: now,
			ExpiresAtNs:   now + ttl.Nanoseconds(),
		})
		if err != nil {
			if isUniqueViolation(err) {
				return ErrMountActive
			}
			return err
		}
		return nil
	})
	if err != nil {
		return Mount{}, err
	}

	if opts.HolderKind == MountHolderFUSE {
		s.fuseLifecycleMu.Lock()
		var upper *Upper
		if opts.Mode == MountModeRW {
			upper, err = s.Upper(ctx, opts.VolumeID, opts.Branch)
			if err != nil {
				cleanCtx, cancel := context.WithTimeout(context.Background(), blockCleanupTimeout)
				_, _ = s.queries.DeleteMount(cleanCtx, string(mountID))
				cancel()
				s.fuseLifecycleMu.Unlock()
				return Mount{}, err
			}
		}
		sess := newFuseSession(
			s,
			mountID,
			opts.VolumeID,
			opts.Branch,
			opts.Mode,
			targetLayerID,
			cleanSubpath,
			rootIno,
			time.Unix(0, mountRow.ExpiresAtNs).UTC(),
			upper,
		)
		s.putFuseSession(mountID, sess)
		s.fuseLifecycleMu.Unlock()
	}

	return mountRowToMount(
		mountRow,
		CommitID(commitRow.ID),
		layer.LayerID(commitRow.LayerID),
		layer.LayerID(branchRow.UpperLayerID),
		branchRow.UpperDirty,
		rootIno,
	), nil
}

func (s *pgStore) HeartbeatMount(ctx context.Context, id MountID, ttl time.Duration) (Mount, error) {
	if ctx == nil {
		return Mount{}, ErrNilContext
	}
	if err := ValidateMountID(id); err != nil {
		return Mount{}, err
	}
	if ttl <= 0 {
		return Mount{}, fmt.Errorf("%w: TTL must be positive", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return Mount{}, err
	}

	var (
		mountRow  sqlcgen.VolumeMount
		branchRow sqlcgen.VolumeBranch
		commitRow sqlcgen.VolumeCommit
	)
	err := s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		now := s.nowNS()
		var err error
		mountRow, err = q.HeartbeatMount(ctx, sqlcgen.HeartbeatMountParams{
			ID:            string(id),
			HeartbeatAtNs: now,
			ExpiresAtNs:   now + ttl.Nanoseconds(),
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		branchRow, err = q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: mountRow.VolumeID,
			Name:     mountRow.Branch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		commitRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: mountRow.VolumeID,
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
		if errors.Is(err, ErrNotFound) {
			s.fuseLifecycleMu.Lock()
			if sess := s.detachFuseSession(id); sess != nil {
				cleanCtx, cancel := context.WithTimeout(context.Background(), blockCleanupTimeout)
				_ = sess.close(cleanCtx)
				cancel()
			}
			s.fuseLifecycleMu.Unlock()
		}
		return Mount{}, err
	}

	rootIno := layer.RootIno
	if sess := s.getFuseSession(id); sess != nil {
		sess.setExpiresAt(time.Unix(0, mountRow.ExpiresAtNs).UTC())
		if sess.upper != nil {
			if err := sess.upper.Sync(ctx); err != nil {
				return Mount{}, err
			}
		}
		rootIno = sess.rootIno
	} else if MountHolderKind(mountRow.HolderKind) == MountHolderFUSE && mountRow.Subpath != "/" {
		_, resolved, err := s.resolveFuseSubpath(
			ctx,
			layer.LayerID(branchRow.UpperLayerID),
			layer.LayerID(commitRow.LayerID),
			mountRow.Subpath,
		)
		if err != nil {
			if !isSubpathGoneErr(err) {
				return Mount{}, err
			}
			rootIno = 0
		} else {
			rootIno = resolved
		}
	}

	return mountRowToMount(
		mountRow,
		CommitID(commitRow.ID),
		layer.LayerID(commitRow.LayerID),
		layer.LayerID(branchRow.UpperLayerID),
		branchRow.UpperDirty,
		rootIno,
	), nil
}

func (s *pgStore) ReleaseMount(ctx context.Context, id MountID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateMountID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	s.fuseLifecycleMu.Lock()
	defer s.fuseLifecycleMu.Unlock()

	if sess := s.getFuseSession(id); sess != nil {
		if err := sess.close(ctx); err != nil {
			return err
		}
	}

	if _, err := s.queries.DeleteMount(ctx, string(id)); err != nil {
		return err
	}
	s.detachFuseSession(id)
	return nil
}

func (s *pgStore) ListMounts(ctx context.Context, volID VolumeID) ([]Mount, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	type branchHead struct {
		commitID     CommitID
		layerID      layer.LayerID
		upperLayerID layer.LayerID
		upperDirty   bool
	}

	type coldSubpath struct {
		idx          int
		upperLayerID layer.LayerID
		layerID      layer.LayerID
		subpath      string
	}

	var (
		out          []Mount
		coldSubpaths []coldSubpath
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolume(ctx, string(volID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		rows, err := q.ListVolumeMounts(ctx, sqlcgen.ListVolumeMountsParams{
			VolumeID:    string(volID),
			ExpiresAtNs: s.nowNS(),
		})
		if err != nil {
			return err
		}
		heads := make(map[string]branchHead)
		out = make([]Mount, len(rows))
		for i, row := range rows {
			h, ok := heads[row.Branch]
			if !ok {
				b, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
					VolumeID: row.VolumeID,
					Name:     row.Branch,
				})
				if err != nil {
					if errors.Is(err, pgx.ErrNoRows) {
						return ErrNotFound
					}
					return err
				}
				c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
					VolumeID: row.VolumeID,
					ID:       b.CommitID,
				})
				if err != nil {
					if errors.Is(err, pgx.ErrNoRows) {
						return ErrNotFound
					}
					return err
				}
				h = branchHead{
					commitID:     CommitID(c.ID),
					layerID:      layer.LayerID(c.LayerID),
					upperLayerID: layer.LayerID(b.UpperLayerID),
					upperDirty:   b.UpperDirty,
				}
				heads[row.Branch] = h
			}
			rootIno := layer.RootIno
			if MountHolderKind(row.HolderKind) == MountHolderFUSE {
				if sess := s.getFuseSession(MountID(row.ID)); sess != nil {
					rootIno = sess.rootIno
				} else if row.Subpath != "/" {
					coldSubpaths = append(coldSubpaths, coldSubpath{
						idx:          i,
						upperLayerID: h.upperLayerID,
						layerID:      h.layerID,
						subpath:      row.Subpath,
					})
					rootIno = 0
				}
			}
			out[i] = mountRowToMount(row, h.commitID, h.layerID, h.upperLayerID, h.upperDirty, rootIno)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, c := range coldSubpaths {
		_, resolved, err := s.resolveFuseSubpath(ctx, c.upperLayerID, c.layerID, c.subpath)
		if err != nil {
			if !isSubpathGoneErr(err) {
				return nil, err
			}
			out[c.idx].RootIno = 0
			continue
		}
		out[c.idx].RootIno = resolved
	}
	return out, nil
}
