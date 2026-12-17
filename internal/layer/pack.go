package layer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

type packTargetInode struct {
	inodeID int64
	ino     Ino
	extents []FileExtent
}

type packInodeUpdate struct {
	inodeID     int64
	ino         Ino
	extentsJSON []byte
	newKeys     []string
}

type packStreamReader struct {
	ctx      context.Context
	objects  objectstore.Store
	segments []packSegment
	segIdx   int
	segOff   int64
}

func (r *packStreamReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for r.segIdx < len(r.segments) {
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
		seg := r.segments[r.segIdx]
		rem := seg.Length - r.segOff
		if rem <= 0 {
			r.segIdx++
			r.segOff = 0
			continue
		}
		toRead := min(int64(len(p)), rem)
		n, err := readObjectExact(r.ctx, r.objects, seg.Key, p[:toRead], seg.ObjectOffset+r.segOff)
		r.segOff += int64(n)
		if r.segOff >= seg.Length {
			r.segIdx++
			r.segOff = 0
		}
		if err != nil {
			return n, err
		}
		if n > 0 {
			return n, nil
		}
	}
	return 0, io.EOF
}

func (s *pgStore) sealLayer(ctx context.Context, id LayerID) (LayerMeta, error) {
	if ctx == nil {
		return LayerMeta{}, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return LayerMeta{}, err
	}
	if err := ctx.Err(); err != nil {
		return LayerMeta{}, err
	}

	unlock := s.acquireSealLock(id)
	defer unlock()

	if err := ctx.Err(); err != nil {
		return LayerMeta{}, err
	}

	var (
		alreadySealed bool
		fastSealed    bool
		sealedMeta    LayerMeta
		segments      []packSegment
		sourceKeys    = make(map[objectstore.ObjectKey]struct{})
		targets       = make(map[Ino]*packTargetInode)
	)

	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayerForUpdate(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if layerRow.State == string(StateSealed) {
			alreadySealed = true
			sealedMeta = layerToMeta(layerRow)
			return nil
		}
		if layerRow.State == string(StateWritable) {
			if err := q.MarkLayerSealing(ctx, string(id)); err != nil {
				return err
			}
		}

		dirtyInos, err := q.ListDirtyFiles(ctx, string(id))
		if err != nil {
			return err
		}
		createdRows, err := q.ListCreatedObjects(ctx, string(id))
		if err != nil {
			return err
		}

		createdSizes := make(map[objectstore.ObjectKey]int64, len(createdRows))
		for _, cr := range createdRows {
			createdSizes[objectstore.ObjectKey(cr.ObjectKey)] = cr.Size
		}

		for _, rawIno := range dirtyInos {
			inodeID, err := q.LookupInodeID(ctx, sqlcgen.LookupInodeIDParams{
				Ino:    rawIno,
				RootID: layerRow.InodeTreeRoot,
			})
			if err != nil {
				return err
			}
			if inodeID == 0 {
				continue
			}
			inodeRow, err := q.GetInode(ctx, inodeID)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					continue
				}
				return err
			}
			if Kind(inodeRow.Kind) != KindRegular {
				continue
			}
			extents, err := unmarshalExtents(inodeRow.Extents)
			if err != nil {
				return err
			}

			var fileSegs []packSegment
			for _, ext := range extents {
				createdSize, isCreated := createdSizes[ext.Key]
				if !isCreated || createdSize >= s.packThreshold {
					continue
				}
				fileSegs = append(fileSegs, packSegment{
					Ino:          Ino(rawIno),
					FileOffset:   ext.FileOffset,
					Length:       ext.Length,
					Key:          ext.Key,
					ObjectOffset: ext.ObjectOffset,
				})
				sourceKeys[ext.Key] = struct{}{}
			}
			if len(fileSegs) > 0 {
				segments = append(segments, fileSegs...)
				targets[Ino(rawIno)] = &packTargetInode{
					inodeID: inodeID,
					ino:     Ino(rawIno),
					extents: extents,
				}
			}
		}

		needPack := len(segments) > 0
		if needPack && len(sourceKeys) == 1 && len(segments) == 1 {
			onlySeg := segments[0]
			if onlySeg.Length == createdSizes[onlySeg.Key] {

				needPack = false
			}
		}

		if !needPack {
			if err := q.ClearDirtyFiles(ctx, string(id)); err != nil {
				return err
			}
			if err := q.ClearCreatedObjects(ctx, string(id)); err != nil {
				return err
			}
			row, err := q.SealLayer(ctx, sqlcgen.SealLayerParams{
				SealedAtNs: s.nowNS(),
				ID:         string(id),
			})
			if err != nil {
				return err
			}
			fastSealed = true
			sealedMeta = layerToMeta(row)
			return nil
		}

		return nil
	}); err != nil {
		return LayerMeta{}, err
	}

	if alreadySealed {
		return sealedMeta, nil
	}
	if fastSealed {
		sweepPendingObjects(ctx, s.db, s.objects, nil, true)
		return sealedMeta, nil
	}

	slices.SortFunc(segments, func(a, b packSegment) int {
		if c := cmp.Compare(a.Ino, b.Ino); c != 0 {
			return c
		}
		return cmp.Compare(a.FileOffset, b.FileOffset)
	})

	reader := &packStreamReader{
		ctx:      ctx,
		objects:  s.objects,
		segments: segments,
	}
	packedExtents, err := s.objects.Put(ctx, reader)
	if err != nil {
		cleanupPutObjects(s.objects, packedExtents)

		if errors.Is(err, objectstore.ErrNotFound) {
			if row, getErr := s.queries.GetLayer(ctx, string(id)); getErr == nil && row.State == string(StateSealed) {
				return layerToMeta(row), nil
			}
		}
		return LayerMeta{}, err
	}

	mapped, err := mapPackedSegments(segments, packedExtents)
	if err != nil {
		cleanupPutObjects(s.objects, packedExtents)
		return LayerMeta{}, err
	}

	updates := make([]packInodeUpdate, 0, len(targets))
	for ino, target := range targets {
		newExtents, err := replacePackedExtents(target.extents, sourceKeys, mapped[ino])
		if err != nil {
			cleanupPutObjects(s.objects, packedExtents)
			return LayerMeta{}, err
		}
		rawExtents, err := marshalExtents(newExtents)
		if err != nil {
			cleanupPutObjects(s.objects, packedExtents)
			return LayerMeta{}, err
		}
		updates = append(updates, packInodeUpdate{
			inodeID:     target.inodeID,
			ino:         ino,
			extentsJSON: rawExtents,
			newKeys:     collectObjectKeys(newExtents),
		})
	}

	slices.SortFunc(updates, func(a, b packInodeUpdate) int {
		return cmp.Compare(a.inodeID, b.inodeID)
	})

	var (
		zeroedKeys    []string
		racedToSealed bool
	)
	nowNS := s.nowNS()
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayerForUpdate(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if layerRow.State == string(StateSealed) {

			racedToSealed = true
			sealedMeta = layerToMeta(layerRow)
			return nil
		}
		if layerRow.State != string(StateSealing) {
			return fmt.Errorf("%w: expected layer %s in sealing state, got %s", ErrIntegrityMismatch, id, layerRow.State)
		}

		objDeltas := make(map[string]int64)
		for _, upd := range updates {
			curInode, err := q.GetInodeForUpdate(ctx, upd.inodeID)
			if err != nil {
				return err
			}
			if curInode.RefCount != 1 {
				return fmt.Errorf("%w: sealing dirty inode %d has ref_count %d", ErrIntegrityMismatch, curInode.ID, curInode.RefCount)
			}
			if err := q.UpdateInodeExtents(ctx, sqlcgen.UpdateInodeExtentsParams{
				ID:         upd.inodeID,
				Extents:    upd.extentsJSON,
				ObjectKeys: upd.newKeys,
			}); err != nil {
				return err
			}
			added, removed := diffObjectKeys(curInode.ObjectKeys, upd.newKeys)
			for _, k := range added {
				objDeltas[k]++
			}
			for _, k := range removed {
				objDeltas[k]--
			}
		}

		zeroedKeys, err = applyObjectRefDeltas(ctx, q, objDeltas, nowNS)
		if err != nil {
			return err
		}
		if err := q.ClearDirtyFiles(ctx, string(id)); err != nil {
			return err
		}
		if err := q.ClearCreatedObjects(ctx, string(id)); err != nil {
			return err
		}
		row, err := q.SealLayer(ctx, sqlcgen.SealLayerParams{
			SealedAtNs: nowNS,
			ID:         string(id),
		})
		if err != nil {
			return err
		}
		sealedMeta = layerToMeta(row)
		return nil
	}); err != nil {
		cleanupPutObjects(s.objects, packedExtents)
		return LayerMeta{}, err
	}

	if racedToSealed {
		cleanupPutObjects(s.objects, packedExtents)
		return sealedMeta, nil
	}

	sweepPendingObjects(ctx, s.db, s.objects, zeroedKeys, true)
	return sealedMeta, nil
}
