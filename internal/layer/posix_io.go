package layer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

func (s *pgStore) ReadAt(ctx context.Context, id LayerID, ino Ino, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return 0, err
	}
	if err := validateIno(ino); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	var (
		extents  []FileExtent
		fileSize int64
	)
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		inodeRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if err := checkRegular(Kind(inodeRow.Kind)); err != nil {
			return err
		}
		extents, err = unmarshalExtents(inodeRow.Extents)
		if err != nil {
			return err
		}
		fileSize = inodeRow.Size
		return nil
	}); err != nil {
		return 0, err
	}

	return readFileExtents(ctx, s.objects, extents, fileSize, dst, off)
}

func (s *pgStore) precheckWritableRegular(ctx context.Context, id LayerID, ino Ino) error {
	return s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if layerRow.State != string(StateWritable) {
			return ErrReadOnly
		}
		inodeRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		return checkRegular(Kind(inodeRow.Kind))
	})
}

func (s *pgStore) WriteAt(ctx context.Context, id LayerID, ino Ino, src []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return 0, err
	}
	if err := validateIno(ino); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if off > math.MaxInt64-int64(len(src)) {
		return 0, fmt.Errorf("%w: write end overflows int64", ErrOutOfRange)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	if err := s.precheckWritableRegular(ctx, id, ino); err != nil {
		return 0, err
	}

	if len(src) == 0 {
		return 0, nil
	}

	putExtents, err := s.objects.Put(ctx, bytes.NewReader(src))
	if err != nil {
		return 0, err
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		readInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if err := checkRegular(Kind(readInode.Kind)); err != nil {
			return err
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, []Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.inodeID(ino)

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared.pendingInodeIncs, []int64{targetID})
		if err != nil {
			return err
		}
		cur := lockedInodes[targetID]

		oldExtents, err := unmarshalExtents(cur.Extents)
		if err != nil {
			return err
		}
		newExtents, writeEnd, err := applyWriteExtents(oldExtents, off, putExtents)
		if err != nil {
			return err
		}
		newSize := max(cur.Size, writeEnd)
		newKeys := collectObjectKeys(newExtents)
		rawExtents, err := marshalExtents(newExtents)
		if err != nil {
			return err
		}

		objDeltas := make(map[string]int64)
		if cur.RefCount > 1 {

			clone, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
				RefCount:      1,
				Ino:           cur.Ino,
				Kind:          cur.Kind,
				Mode:          cur.Mode,
				Uid:           cur.Uid,
				Gid:           cur.Gid,
				Nlink:         cur.Nlink,
				Size:          newSize,
				Rdev:          cur.Rdev,
				AtimeNs:       cur.AtimeNs,
				MtimeNs:       nowNS,
				CtimeNs:       nowNS,
				ParentIno:     cur.ParentIno,
				EntryCount:    cur.EntryCount,
				DirRootID:     cur.DirRootID,
				SymlinkTarget: cur.SymlinkTarget,
				Xattrs:        slices.Clone(cur.Xattrs),
				Extents:       rawExtents,
				ObjectKeys:    newKeys,
			})
			if err != nil {
				return err
			}
			if err := prepared.setInodeID(ctx, q, ino, clone.ID); err != nil {
				return err
			}
			deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
				Ids:    []int64{cur.ID},
				Deltas: []int64{1},
			})
			if err != nil {
				return err
			}
			if len(deleted) > 0 {
				return fmt.Errorf("%w: unexpected deletion of shared inode %d during WriteAt", ErrIntegrityMismatch, cur.ID)
			}
			for _, k := range newKeys {
				objDeltas[k]++
			}
		} else {
			added, removed := diffObjectKeys(cur.ObjectKeys, newKeys)
			for _, k := range added {
				objDeltas[k]++
			}
			for _, k := range removed {
				objDeltas[k]--
			}
			cur.Size = newSize
			cur.MtimeNs = nowNS
			cur.CtimeNs = nowNS
			cur.Extents = rawExtents
			cur.ObjectKeys = newKeys
			if err := updateInodeRow(ctx, q, cur); err != nil {
				return err
			}
		}

		zeroedKeys, err = applyObjectRefDeltas(ctx, q, objDeltas, nowNS)
		if err != nil {
			return err
		}
		if len(putExtents) > 0 {
			if err := q.UpsertDirtyFile(ctx, sqlcgen.UpsertDirtyFileParams{
				LayerID: string(id),
				Ino:     int64(ino),
			}); err != nil {
				return err
			}
			for _, ext := range putExtents {
				if err := q.UpsertCreatedObject(ctx, sqlcgen.UpsertCreatedObjectParams{
					LayerID:   string(id),
					ObjectKey: string(ext.Key),
					Size:      ext.Length,
				}); err != nil {
					return err
				}
			}
		}

		if prepared.rootChanged {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		cleanupPutObjects(s.objects, putExtents)
		return 0, err
	}

	if len(zeroedKeys) > 0 {
		sweepPendingObjects(ctx, s.db, s.objects, zeroedKeys, false)
	}
	return len(src), nil
}

func (s *pgStore) Truncate(ctx context.Context, id LayerID, ino Ino, size int64) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return err
	}
	if err := validateIno(ino); err != nil {
		return err
	}
	if size < 0 {
		return fmt.Errorf("%w: negative truncate size %d", ErrInvalidInput, size)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		readInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if err := checkRegular(Kind(readInode.Kind)); err != nil {
			return err
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, []Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.inodeID(ino)

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared.pendingInodeIncs, []int64{targetID})
		if err != nil {
			return err
		}
		cur := lockedInodes[targetID]
		oldSize := cur.Size

		oldExtents, err := unmarshalExtents(cur.Extents)
		if err != nil {
			return err
		}
		newExtents, err := applyTruncateExtents(oldExtents, size)
		if err != nil {
			return err
		}
		newKeys := collectObjectKeys(newExtents)
		rawExtents, err := marshalExtents(newExtents)
		if err != nil {
			return err
		}

		objDeltas := make(map[string]int64)
		if cur.RefCount > 1 {
			clone, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
				RefCount:      1,
				Ino:           cur.Ino,
				Kind:          cur.Kind,
				Mode:          cur.Mode,
				Uid:           cur.Uid,
				Gid:           cur.Gid,
				Nlink:         cur.Nlink,
				Size:          size,
				Rdev:          cur.Rdev,
				AtimeNs:       cur.AtimeNs,
				MtimeNs:       nowNS,
				CtimeNs:       nowNS,
				ParentIno:     cur.ParentIno,
				EntryCount:    cur.EntryCount,
				DirRootID:     cur.DirRootID,
				SymlinkTarget: cur.SymlinkTarget,
				Xattrs:        slices.Clone(cur.Xattrs),
				Extents:       rawExtents,
				ObjectKeys:    newKeys,
			})
			if err != nil {
				return err
			}
			if err := prepared.setInodeID(ctx, q, ino, clone.ID); err != nil {
				return err
			}
			deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
				Ids:    []int64{cur.ID},
				Deltas: []int64{1},
			})
			if err != nil {
				return err
			}
			if len(deleted) > 0 {
				return fmt.Errorf("%w: unexpected deletion of shared inode %d during Truncate", ErrIntegrityMismatch, cur.ID)
			}
			for _, k := range newKeys {
				objDeltas[k]++
			}
		} else {
			added, removed := diffObjectKeys(cur.ObjectKeys, newKeys)
			for _, k := range added {
				objDeltas[k]++
			}
			for _, k := range removed {
				objDeltas[k]--
			}
			cur.Size = size
			cur.MtimeNs = nowNS
			cur.CtimeNs = nowNS
			cur.Extents = rawExtents
			cur.ObjectKeys = newKeys
			if err := updateInodeRow(ctx, q, cur); err != nil {
				return err
			}
		}

		zeroedKeys, err = applyObjectRefDeltas(ctx, q, objDeltas, nowNS)
		if err != nil {
			return err
		}
		if size < oldSize && len(newExtents) > 0 {

			if err := q.UpsertDirtyFile(ctx, sqlcgen.UpsertDirtyFileParams{
				LayerID: string(id),
				Ino:     int64(ino),
			}); err != nil {
				return err
			}
		}

		if prepared.rootChanged {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}

	if len(zeroedKeys) > 0 {
		sweepPendingObjects(ctx, s.db, s.objects, zeroedKeys, false)
	}
	return nil
}

func (s *pgStore) WriteFile(ctx context.Context, id LayerID, ino Ino, r io.Reader) (int64, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return 0, err
	}
	if err := validateIno(ino); err != nil {
		return 0, err
	}
	if r == nil {
		return 0, fmt.Errorf("%w: reader must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	if err := s.precheckWritableRegular(ctx, id, ino); err != nil {
		return 0, err
	}

	putExtents, err := s.objects.Put(ctx, r)
	if err != nil {
		return 0, err
	}

	newExtents, totalSize, err := applyWriteExtents(nil, 0, putExtents)
	if err != nil {
		cleanupPutObjects(s.objects, putExtents)
		return 0, err
	}
	newKeys := collectObjectKeys(newExtents)
	rawExtents, err := marshalExtents(newExtents)
	if err != nil {
		cleanupPutObjects(s.objects, putExtents)
		return 0, err
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		readInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if err := checkRegular(Kind(readInode.Kind)); err != nil {
			return err
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, []Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.inodeID(ino)

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared.pendingInodeIncs, []int64{targetID})
		if err != nil {
			return err
		}
		cur := lockedInodes[targetID]

		objDeltas := make(map[string]int64)
		if cur.RefCount > 1 {
			clone, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
				RefCount:      1,
				Ino:           cur.Ino,
				Kind:          cur.Kind,
				Mode:          cur.Mode,
				Uid:           cur.Uid,
				Gid:           cur.Gid,
				Nlink:         cur.Nlink,
				Size:          totalSize,
				Rdev:          cur.Rdev,
				AtimeNs:       cur.AtimeNs,
				MtimeNs:       nowNS,
				CtimeNs:       nowNS,
				ParentIno:     cur.ParentIno,
				EntryCount:    cur.EntryCount,
				DirRootID:     cur.DirRootID,
				SymlinkTarget: cur.SymlinkTarget,
				Xattrs:        slices.Clone(cur.Xattrs),
				Extents:       rawExtents,
				ObjectKeys:    newKeys,
			})
			if err != nil {
				return err
			}
			if err := prepared.setInodeID(ctx, q, ino, clone.ID); err != nil {
				return err
			}
			deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
				Ids:    []int64{cur.ID},
				Deltas: []int64{1},
			})
			if err != nil {
				return err
			}
			if len(deleted) > 0 {
				return fmt.Errorf("%w: unexpected deletion of shared inode %d during WriteFile", ErrIntegrityMismatch, cur.ID)
			}
			for _, k := range newKeys {
				objDeltas[k]++
			}
		} else {
			added, removed := diffObjectKeys(cur.ObjectKeys, newKeys)
			for _, k := range added {
				objDeltas[k]++
			}
			for _, k := range removed {
				objDeltas[k]--
			}
			cur.Size = totalSize
			cur.MtimeNs = nowNS
			cur.CtimeNs = nowNS
			cur.Extents = rawExtents
			cur.ObjectKeys = newKeys
			if err := updateInodeRow(ctx, q, cur); err != nil {
				return err
			}
		}

		zeroedKeys, err = applyObjectRefDeltas(ctx, q, objDeltas, nowNS)
		if err != nil {
			return err
		}
		if len(putExtents) > 0 {
			if err := q.UpsertDirtyFile(ctx, sqlcgen.UpsertDirtyFileParams{
				LayerID: string(id),
				Ino:     int64(ino),
			}); err != nil {
				return err
			}
			for _, ext := range putExtents {
				if err := q.UpsertCreatedObject(ctx, sqlcgen.UpsertCreatedObjectParams{
					LayerID:   string(id),
					ObjectKey: string(ext.Key),
					Size:      ext.Length,
				}); err != nil {
					return err
				}
			}
		}

		if prepared.rootChanged {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		cleanupPutObjects(s.objects, putExtents)
		return 0, err
	}

	if len(zeroedKeys) > 0 {
		sweepPendingObjects(ctx, s.db, s.objects, zeroedKeys, false)
	}
	return totalSize, nil
}
