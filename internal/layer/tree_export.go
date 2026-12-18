package layer

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

const exportBatchSize = 4096

func decodeXattrs(raw []byte) (map[string][]byte, error) {
	encoded, err := unmarshalXattrs(raw)
	if err != nil {
		return nil, err
	}
	if len(encoded) == 0 {
		return nil, nil
	}
	out := make(map[string][]byte, len(encoded))
	for name, val := range encoded {
		decoded, err := base64.StdEncoding.DecodeString(val)
		if err != nil {
			return nil, fmt.Errorf("%w: decode xattr %q: %w", ErrIntegrityMismatch, name, err)
		}
		if decoded == nil {
			decoded = []byte{}
		}
		out[name] = decoded
	}
	return out, nil
}

func loadExportedInodes(ctx context.Context, q *sqlcgen.Queries, inodeIDs []int64, resolveAllKinds bool) ([]ExportedInode, error) {
	if len(inodeIDs) == 0 {
		return []ExportedInode{}, nil
	}

	uniqIDs := slices.Clone(inodeIDs)
	slices.Sort(uniqIDs)
	uniqIDs = slices.Compact(uniqIDs)

	rows := make([]sqlcgen.LayerInode, 0, len(uniqIDs))
	for start := 0; start < len(uniqIDs); start += exportBatchSize {
		end := min(start+exportBatchSize, len(uniqIDs))
		batch, err := q.GetInodesByIDs(ctx, uniqIDs[start:end])
		if err != nil {
			return nil, err
		}
		rows = append(rows, batch...)
	}
	if len(rows) != len(uniqIDs) {
		return nil, fmt.Errorf("%w: loaded %d inodes, expected %d", ErrIntegrityMismatch, len(rows), len(uniqIDs))
	}

	slices.SortFunc(rows, func(a, b sqlcgen.LayerInode) int {
		return cmp.Compare(a.Ino, b.Ino)
	})

	kindByIno := make(map[Ino]Kind, len(rows))
	var dirRootIDs []int64
	for _, row := range rows {
		kind := Kind(row.Kind)
		kindByIno[Ino(row.Ino)] = kind
		if kind == KindDir && row.DirRootID.Valid && row.DirRootID.Int64 > 0 {
			dirRootIDs = append(dirRootIDs, row.DirRootID.Int64)
		}
	}

	dirEntriesByRoot := make(map[int64][]DirEntry, len(dirRootIDs))
	if len(dirRootIDs) > 0 {
		slices.Sort(dirRootIDs)
		dirRootIDs = slices.Compact(dirRootIDs)
		for start := 0; start < len(dirRootIDs); start += exportBatchSize {
			end := min(start+exportBatchSize, len(dirRootIDs))
			leaves, err := q.CollectDirLeafEntriesBatch(ctx, dirRootIDs[start:end])
			if err != nil {
				return nil, err
			}
			for _, leaf := range leaves {
				m, err := unmarshalDirEntries(leaf.Entries)
				if err != nil {
					return nil, err
				}
				list := dirEntriesByRoot[leaf.OriginRootID]
				for name, childIno := range m {
					list = append(list, DirEntry{
						Name: name,
						Ino:  Ino(childIno),
					})
				}
				dirEntriesByRoot[leaf.OriginRootID] = list
			}
		}
	}

	out := make([]ExportedInode, len(rows))
	for i, row := range rows {
		xattrs, err := decodeXattrs(row.Xattrs)
		if err != nil {
			return nil, err
		}
		exp := ExportedInode{
			Attr:          inodeToAttr(row),
			ParentIno:     Ino(row.ParentIno),
			SymlinkTarget: row.SymlinkTarget,
			Xattrs:        xattrs,
		}
		switch exp.Attr.Kind {
		case KindRegular:
			extents, err := unmarshalExtents(row.Extents)
			if err != nil {
				return nil, err
			}
			exp.Extents = extents
		case KindDir:
			entries := dirEntriesByRoot[nullableInt64(row.DirRootID)]
			if entries == nil {
				entries = []DirEntry{}
			} else {
				entries = slices.Clone(entries)
			}
			slices.SortFunc(entries, func(a, b DirEntry) int {
				return cmp.Compare(a.Name, b.Name)
			})
			for j := range entries {
				if k, ok := kindByIno[entries[j].Ino]; ok {
					entries[j].Kind = k
				} else if resolveAllKinds {
					return nil, fmt.Errorf("%w: dir ino %d references missing child ino %d", ErrIntegrityMismatch, exp.Attr.Ino, entries[j].Ino)
				}
			}
			exp.Entries = entries
		}
		out[i] = exp
	}

	return out, nil
}

func (s *pgStore) ExportTree(ctx context.Context, id LayerID) ([]ExportedInode, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var result []ExportedInode
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if layerRow.State != string(StateSealed) {
			return ErrNotSealed
		}

		inodeIDs, err := q.ListInodeTreeInodeIDs(ctx, layerRow.InodeTreeRoot)
		if err != nil {
			return err
		}
		result, err = loadExportedInodes(ctx, q, inodeIDs, true)
		return err
	}); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *pgStore) ExportTreeDelta(ctx context.Context, baseID, targetID LayerID) (TreeDelta, error) {
	if ctx == nil {
		return TreeDelta{}, ErrNilContext
	}
	if err := ValidateLayerID(baseID); err != nil {
		return TreeDelta{}, err
	}
	if err := ValidateLayerID(targetID); err != nil {
		return TreeDelta{}, err
	}
	if err := ctx.Err(); err != nil {
		return TreeDelta{}, err
	}

	var delta TreeDelta
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		baseLayer, err := q.GetLayer(ctx, string(baseID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if baseLayer.State != string(StateSealed) {
			return ErrNotSealed
		}
		if baseID == targetID {
			delta = TreeDelta{SameTree: true}
			return nil
		}

		targetLayer, err := q.GetLayer(ctx, string(targetID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if targetLayer.State != string(StateSealed) {
			return ErrNotSealed
		}
		if baseLayer.InodeTreeRoot == targetLayer.InodeTreeRoot {
			delta = TreeDelta{SameTree: true}
			return nil
		}

		changes, err := collectInodeChanges(ctx, q, baseLayer.InodeTreeRoot, targetLayer.InodeTreeRoot)
		if err != nil {
			return err
		}
		if len(changes) == 0 {
			delta = TreeDelta{SameTree: true}
			return nil
		}

		var deletedInos []Ino
		var upsertedIDs []int64
		for ino, ch := range changes {
			if ch.newID == 0 {
				deletedInos = append(deletedInos, ino)
			} else {
				upsertedIDs = append(upsertedIDs, ch.newID)
			}
		}
		slices.Sort(deletedInos)

		upserted, err := loadExportedInodes(ctx, q, upsertedIDs, false)
		if err != nil {
			return err
		}
		delta = TreeDelta{
			SameTree:    false,
			DeletedInos: deletedInos,
			Upserted:    upserted,
		}
		return nil
	}); err != nil {
		return TreeDelta{}, err
	}
	return delta, nil
}

func (s *pgStore) ReadExtent(ctx context.Context, ext FileExtent, dst []byte, relOff int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := validateFileExtentItem(ext, 0); err != nil {
		return 0, err
	}
	if relOff < 0 {
		return 0, fmt.Errorf("%w: negative relative offset %d", ErrOutOfRange, relOff)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if relOff >= ext.Length {
		return 0, io.EOF
	}

	avail := ext.Length - relOff
	want := int64(len(dst))
	hitEOF := false
	if want > avail {
		want = avail
		hitEOF = true
	}

	n, err := readObjectExact(ctx, s.objects, ext.Key, dst[:want], ext.ObjectOffset+relOff)
	if err != nil {
		return n, err
	}
	if hitEOF {
		return n, io.EOF
	}
	return n, nil
}

func (s *pgStore) ReadExtentBatch(ctx context.Context, reqs []ExtentReadRequest) ([]ExtentReadResult, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(reqs) == 0 {
		return nil, nil
	}

	type plannedReq struct {
		reqIdx int
		want   int
		hitEOF bool
	}

	results := make([]ExtentReadResult, len(reqs))
	objReqs := make([]objectstore.ReadRequest, 0, len(reqs))
	planned := make([]plannedReq, 0, len(reqs))

	for i, req := range reqs {
		if err := validateFileExtentItem(req.Extent, 0); err != nil {
			results[i].Err = err
			continue
		}
		if req.RelOff < 0 {
			results[i].Err = fmt.Errorf("%w: negative relative offset %d", ErrOutOfRange, req.RelOff)
			continue
		}
		if len(req.Dst) == 0 {
			continue
		}
		if req.RelOff >= req.Extent.Length {
			results[i].Err = io.EOF
			continue
		}

		avail := req.Extent.Length - req.RelOff
		want := int64(len(req.Dst))
		hitEOF := false
		if want > avail {
			want = avail
			hitEOF = true
		}

		objReqs = append(objReqs, objectstore.ReadRequest{
			Key:    req.Extent.Key,
			Offset: req.Extent.ObjectOffset + req.RelOff,
			Dst:    req.Dst[:want],
		})
		planned = append(planned, plannedReq{
			reqIdx: i,
			want:   int(want),
			hitEOF: hitEOF,
		})
	}

	if len(objReqs) == 0 {
		return results, nil
	}
	if len(objReqs) == 1 {
		p := planned[0]
		o := objReqs[0]
		n, err := readObjectExact(ctx, s.objects, o.Key, o.Dst, o.Offset)
		if err == nil && p.hitEOF {
			err = io.EOF
		}
		results[p.reqIdx] = ExtentReadResult{N: n, Err: err}
		return results, nil
	}

	objRes, err := s.objects.ReadBatch(ctx, objReqs)
	if err != nil {
		return results, err
	}
	if len(objRes) != len(objReqs) {
		return results, fmt.Errorf(
			"%w: ReadBatch returned %d results for %d requests",
			ErrIntegrityMismatch,
			len(objRes),
			len(objReqs),
		)
	}

	for j, p := range planned {
		o := objReqs[j]
		res := objRes[j]
		if res.N == p.want && (res.Err == nil || errors.Is(res.Err, io.EOF)) {
			var outErr error
			if p.hitEOF {
				outErr = io.EOF
			}
			results[p.reqIdx] = ExtentReadResult{N: res.N, Err: outErr}
			continue
		}
		if res.Err != nil {
			mappedErr := res.Err
			if errors.Is(res.Err, io.EOF) {
				mappedErr = fmt.Errorf(
					"%w: object %s truncated at offset %d (expected %d bytes, read %d)",
					ErrIntegrityMismatch,
					o.Key,
					o.Offset,
					p.want,
					res.N,
				)
			}
			results[p.reqIdx] = ExtentReadResult{N: res.N, Err: mappedErr}
			continue
		}
		if res.N == 0 {
			results[p.reqIdx] = ExtentReadResult{
				N: 0,
				Err: fmt.Errorf(
					"%w: object %s returned zero bytes at offset %d",
					ErrIntegrityMismatch,
					o.Key,
					o.Offset,
				),
			}
			continue
		}
		remN, remErr := readObjectExact(ctx, s.objects, o.Key, o.Dst[res.N:], o.Offset+int64(res.N))
		if remErr == nil && p.hitEOF {
			remErr = io.EOF
		}
		results[p.reqIdx] = ExtentReadResult{N: res.N + remN, Err: remErr}
	}

	return results, nil
}
