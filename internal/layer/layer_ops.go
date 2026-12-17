package layer

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

func (s *pgStore) Create(ctx context.Context) (LayerMeta, error) {
	if ctx == nil {
		return LayerMeta{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return LayerMeta{}, err
	}

	id, err := GenerateLayerID()
	if err != nil {
		return LayerMeta{}, err
	}
	nowNS := s.nowNS()

	var layerRow sqlcgen.LayerLayer
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		rootInode, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
			RefCount:      1,
			Ino:           int64(RootIno),
			Kind:          int16(KindDir),
			Mode:          0o755,
			Uid:           0,
			Gid:           0,
			Nlink:         2,
			Size:          0,
			Rdev:          0,
			AtimeNs:       nowNS,
			MtimeNs:       nowNS,
			CtimeNs:       nowNS,
			ParentIno:     int64(RootIno),
			EntryCount:    0,
			DirRootID:     pgtype.Int8{Valid: false},
			SymlinkTarget: "",
			Xattrs:        []byte("{}"),
			Extents:       []byte("[]"),
			ObjectKeys:    []string{},
		})
		if err != nil {
			return err
		}

		children := make([]int64, inodeTreeFanout)
		children[inodeTreeSlot(RootIno, 0)] = rootInode.ID
		treeRoot, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
			RefCount: 1,
			Level:    0,
			Children: children,
		})
		if err != nil {
			return err
		}

		if err := q.InsertLayer(ctx, sqlcgen.InsertLayerParams{
			ID:            string(id),
			State:         string(StateWritable),
			InodeTreeRoot: treeRoot.ID,
			NextIno:       int64(RootIno) + 1,
			CreatedAtNs:   nowNS,
			SealedAtNs:    pgtype.Int8{Valid: false},
		}); err != nil {
			return err
		}

		layerRow = sqlcgen.LayerLayer{
			ID:            string(id),
			State:         string(StateWritable),
			InodeTreeRoot: treeRoot.ID,
			NextIno:       int64(RootIno) + 1,
			CreatedAtNs:   nowNS,
		}
		return nil
	}); err != nil {
		return LayerMeta{}, err
	}

	return layerToMeta(layerRow), nil
}

func (s *pgStore) StatLayer(ctx context.Context, id LayerID) (LayerMeta, error) {
	if ctx == nil {
		return LayerMeta{}, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return LayerMeta{}, err
	}
	if err := ctx.Err(); err != nil {
		return LayerMeta{}, err
	}

	row, err := s.queries.GetLayer(ctx, string(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return LayerMeta{}, ErrNotFound
		}
		return LayerMeta{}, err
	}
	return layerToMeta(row), nil
}

func (s *pgStore) Seal(ctx context.Context, id LayerID) (LayerMeta, error) {
	return s.sealLayer(ctx, id)
}

func (s *pgStore) Clone(ctx context.Context, baseID LayerID) (LayerMeta, error) {
	if ctx == nil {
		return LayerMeta{}, ErrNilContext
	}
	if err := ValidateLayerID(baseID); err != nil {
		return LayerMeta{}, err
	}
	if err := ctx.Err(); err != nil {
		return LayerMeta{}, err
	}

	newID, err := GenerateLayerID()
	if err != nil {
		return LayerMeta{}, err
	}
	nowNS := s.nowNS()

	var createdRow sqlcgen.LayerLayer
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		base, err := q.GetLayerForShare(ctx, string(baseID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if base.State != string(StateSealed) {
			return ErrNotSealed
		}

		if err := q.IncInodeTreeNodeRefs(ctx, sqlcgen.IncInodeTreeNodeRefsParams{
			Ids:    []int64{base.InodeTreeRoot},
			Deltas: []int64{1},
		}); err != nil {
			return err
		}

		if err := q.InsertLayer(ctx, sqlcgen.InsertLayerParams{
			ID:            string(newID),
			State:         string(StateWritable),
			InodeTreeRoot: base.InodeTreeRoot,
			NextIno:       base.NextIno,
			CreatedAtNs:   nowNS,
			SealedAtNs:    pgtype.Int8{Valid: false},
		}); err != nil {
			return err
		}

		createdRow = sqlcgen.LayerLayer{
			ID:            string(newID),
			State:         string(StateWritable),
			InodeTreeRoot: base.InodeTreeRoot,
			NextIno:       base.NextIno,
			CreatedAtNs:   nowNS,
		}
		return nil
	}); err != nil {
		return LayerMeta{}, err
	}

	return layerToMeta(createdRow), nil
}

func (s *pgStore) Delete(ctx context.Context, id LayerID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetLayerForUpdate(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}

		if err := q.DeleteLayer(ctx, string(id)); err != nil {
			return err
		}
		zeroedKeys, err = releaseInodeTreeSubtree(ctx, q, row.InodeTreeRoot, nowNS)
		return err
	}); err != nil {
		return err
	}

	sweepPendingObjects(ctx, s.db, s.objects, zeroedKeys, true)
	return nil
}
