package layer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

type exactSizeReader struct {
	idx      int
	ino      Ino
	r        io.Reader
	expected int64
	read     int64
	done     bool
}

func (r *exactSizeReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	rem := r.expected - r.read
	if int64(len(p)) > rem {
		p = p[:rem]
	}

	n, err := r.r.Read(p)
	r.read += int64(n)
	if err != nil {
		if errors.Is(err, io.EOF) {
			if r.read < r.expected {
				return n, fmt.Errorf(
					"%w: write %d for ino %d: %w (expected %d bytes, got %d)",
					ErrInvalidInput,
					r.idx,
					r.ino,
					io.ErrUnexpectedEOF,
					r.expected,
					r.read,
				)
			}
			r.done = true
			return n, io.EOF
		}
		return n, err
	}

	if r.read == r.expected {
		var extra [1]byte
		for range 100 {
			m, probeErr := r.r.Read(extra[:])
			if m > 0 {
				return n, fmt.Errorf(
					"%w: write %d for ino %d exceeds declared size %d",
					ErrInvalidInput,
					r.idx,
					r.ino,
					r.expected,
				)
			}
			if errors.Is(probeErr, io.EOF) {
				r.done = true
				return n, io.EOF
			}
			if probeErr != nil {
				return n, probeErr
			}
		}
		return n, io.ErrNoProgress
	}

	return n, nil
}

type batchInodeState struct {
	origRow    sqlcgen.LayerInode
	curSize    int64
	curExtents []FileExtent
	modified   bool
	dirty      bool
}

func fileExtentsToObjectExtents(exts []FileExtent) []objectstore.Extent {
	if len(exts) == 0 {
		return nil
	}
	out := make([]objectstore.Extent, len(exts))
	for i, e := range exts {
		out[i] = objectstore.Extent{
			Key:    e.Key,
			Offset: e.ObjectOffset,
			Length: e.Length,
		}
	}
	return out
}

func (s *pgStore) precheckWritableRegularBatch(ctx context.Context, id LayerID, uniqInos []Ino) error {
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
		for _, ino := range uniqInos {
			inodeRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
			if err != nil {
				return err
			}
			if err := checkRegular(Kind(inodeRow.Kind)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *pgStore) WriteFilesBatch(ctx context.Context, id LayerID, writes []FileDataWrite) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	uniqInos := make([]Ino, 0, len(writes))
	var (
		segments []packSegment
		readers  []io.Reader
		totalPut int64
	)
	for i, w := range writes {
		if err := validateIno(w.Ino); err != nil {
			return err
		}
		if w.Offset < 0 {
			return fmt.Errorf("%w: write %d negative offset %d", ErrOutOfRange, i, w.Offset)
		}
		if w.Size < 0 {
			return fmt.Errorf("%w: write %d negative size %d", ErrInvalidInput, i, w.Size)
		}
		if w.Offset > math.MaxInt64-w.Size {
			return fmt.Errorf("%w: write %d range overflows int64", ErrOutOfRange, i)
		}
		if w.PunchHole {
			if w.Replace || w.Truncate {
				return fmt.Errorf("%w: write %d PunchHole cannot be combined with Replace or Truncate", ErrInvalidInput, i)
			}
			if w.Size <= 0 {
				return fmt.Errorf("%w: write %d PunchHole requires positive size %d", ErrInvalidInput, i, w.Size)
			}
			if w.Reader != nil {
				return fmt.Errorf("%w: write %d PunchHole requires nil reader", ErrInvalidInput, i)
			}
		} else if w.Truncate {
			if w.Replace {
				return fmt.Errorf("%w: write %d Truncate cannot be combined with Replace", ErrInvalidInput, i)
			}
			if w.Size != 0 {
				return fmt.Errorf("%w: write %d Truncate requires zero size %d", ErrInvalidInput, i, w.Size)
			}
			if w.Reader != nil {
				return fmt.Errorf("%w: write %d Truncate requires nil reader", ErrInvalidInput, i)
			}
		} else if w.Size > 0 {
			if w.Reader == nil {
				return fmt.Errorf("%w: write %d reader must not be nil", ErrInvalidInput, i)
			}
			if totalPut > math.MaxInt64-w.Size {
				return fmt.Errorf("%w: total batch write size overflows int64", ErrInvalidInput)
			}
			totalPut += w.Size
			segments = append(segments, packSegment{
				Ino:        Ino(i + 1),
				FileOffset: 0,
				Length:     w.Size,
			})
			readers = append(readers, &exactSizeReader{
				idx:      i,
				ino:      w.Ino,
				r:        w.Reader,
				expected: w.Size,
			})
		}
		uniqInos = append(uniqInos, w.Ino)
	}
	slices.Sort(uniqInos)
	uniqInos = slices.Compact(uniqInos)

	if err := s.precheckWritableRegularBatch(ctx, id, uniqInos); err != nil {
		return err
	}
	if len(writes) == 0 {
		return nil
	}

	var (
		putExtents []objectstore.Extent
		mapped     map[Ino][]FileExtent
	)
	if len(readers) > 0 {
		var err error
		putExtents, err = s.objects.Put(ctx, io.MultiReader(readers...))
		if err != nil {
			cleanupPutObjects(s.objects, putExtents)
			return err
		}
		mapped, err = mapPackedSegments(segments, putExtents)
		if err != nil {
			cleanupPutObjects(s.objects, putExtents)
			return err
		}
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		for _, ino := range uniqInos {
			readInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
			if err != nil {
				return err
			}
			if err := checkRegular(Kind(readInode.Kind)); err != nil {
				return err
			}
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, uniqInos)
		if err != nil {
			return err
		}
		targetIDs := make([]int64, len(uniqInos))
		for i, ino := range uniqInos {
			targetIDs[i] = prepared.inodeID(ino)
		}

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared.pendingInodeIncs, targetIDs)
		if err != nil {
			return err
		}

		states := make(map[Ino]*batchInodeState, len(uniqInos))
		for _, ino := range uniqInos {
			row := lockedInodes[prepared.inodeID(ino)]
			exts, err := unmarshalExtents(row.Extents)
			if err != nil {
				return err
			}
			states[ino] = &batchInodeState{
				origRow:    row,
				curSize:    row.Size,
				curExtents: exts,
			}
		}

		for i, w := range writes {
			st := states[w.Ino]
			if w.PunchHole {
				newExts, err := applyPunchHoleExtents(st.curExtents, w.Offset, w.Size)
				if err != nil {
					return err
				}
				st.curExtents = newExts
				st.modified = true
				continue
			}
			if w.Truncate {
				newExts, err := applyTruncateExtents(st.curExtents, w.Offset)
				if err != nil {
					return err
				}
				st.curExtents = newExts
				st.curSize = w.Offset
				st.modified = true
				continue
			}
			if w.Replace {
				st.modified = true
				if w.Size == 0 {
					st.curExtents = []FileExtent{}
					st.curSize = w.Offset
					st.dirty = false
				} else {
					writeObjExts := fileExtentsToObjectExtents(mapped[Ino(i+1)])
					newExts, writeEnd, err := applyWriteExtents(nil, w.Offset, writeObjExts)
					if err != nil {
						return err
					}
					st.curExtents = newExts
					st.curSize = writeEnd
					st.dirty = true
				}
				continue
			}

			if w.Size == 0 {
				continue
			}
			writeObjExts := fileExtentsToObjectExtents(mapped[Ino(i+1)])
			newExts, writeEnd, err := applyWriteExtents(st.curExtents, w.Offset, writeObjExts)
			if err != nil {
				return err
			}
			st.curExtents = newExts
			st.curSize = max(st.curSize, writeEnd)
			st.modified = true
			st.dirty = true
		}

		objDeltas := make(map[string]int64)
		referencedKeys := make(map[string]struct{})
		var (
			decInodeIDs    []int64
			decInodeDeltas []int64
		)

		for _, ino := range uniqInos {
			st := states[ino]
			if !st.modified {
				continue
			}

			newKeys := collectObjectKeys(st.curExtents)
			for _, k := range newKeys {
				referencedKeys[k] = struct{}{}
			}
			rawExtents, err := marshalExtents(st.curExtents)
			if err != nil {
				return err
			}

			cur := st.origRow
			if cur.RefCount > 1 {
				clone, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
					RefCount:      1,
					Ino:           cur.Ino,
					Kind:          cur.Kind,
					Mode:          cur.Mode,
					Uid:           cur.Uid,
					Gid:           cur.Gid,
					Nlink:         cur.Nlink,
					Size:          st.curSize,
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
				decInodeIDs = append(decInodeIDs, cur.ID)
				decInodeDeltas = append(decInodeDeltas, 1)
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
				cur.Size = st.curSize
				cur.MtimeNs = nowNS
				cur.CtimeNs = nowNS
				cur.Extents = rawExtents
				cur.ObjectKeys = newKeys
				if err := updateInodeRow(ctx, q, cur); err != nil {
					return err
				}
			}

			if st.dirty && len(st.curExtents) > 0 {
				if err := q.UpsertDirtyFile(ctx, sqlcgen.UpsertDirtyFileParams{
					LayerID: string(id),
					Ino:     int64(ino),
				}); err != nil {
					return err
				}
			}
		}

		if len(decInodeIDs) > 0 {
			deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
				Ids:    decInodeIDs,
				Deltas: decInodeDeltas,
			})
			if err != nil {
				return err
			}
			if len(deleted) > 0 {
				return fmt.Errorf("%w: unexpected deletion of shared inode during WriteFilesBatch", ErrIntegrityMismatch)
			}
		}

		zeroedKeys, err = applyObjectRefDeltas(ctx, q, objDeltas, nowNS)
		if err != nil {
			return err
		}

		var unreferencedPutKeys []string
		for _, ext := range putExtents {
			k := string(ext.Key)
			if _, ok := referencedKeys[k]; ok {
				if err := q.UpsertCreatedObject(ctx, sqlcgen.UpsertCreatedObjectParams{
					LayerID:   string(id),
					ObjectKey: k,
					Size:      ext.Length,
				}); err != nil {
					return err
				}
			} else {
				unreferencedPutKeys = append(unreferencedPutKeys, k)
			}
		}
		if len(unreferencedPutKeys) > 0 {
			slices.Sort(unreferencedPutKeys)
			unreferencedPutKeys = slices.Compact(unreferencedPutKeys)
			if err := q.InsertPendingObjectDeletes(ctx, sqlcgen.InsertPendingObjectDeletesParams{
				CreatedAtNs: nowNS,
				ObjectKeys:  unreferencedPutKeys,
			}); err != nil {
				return err
			}
			zeroedKeys = append(zeroedKeys, unreferencedPutKeys...)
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
		return err
	}

	if len(zeroedKeys) > 0 {
		sweepPendingObjects(ctx, s.db, s.objects, zeroedKeys, false)
	}
	return nil
}
